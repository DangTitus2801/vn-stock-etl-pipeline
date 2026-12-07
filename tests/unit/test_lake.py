"""Unit tests for the append-only Hive-partitioned Parquet lake (F9, IT-06)."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import CompanyProfile, EquityBar, FxRate
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.storage.lake import (
    AppendOnlyParquetLake,
    LakeChecksumError,
    LakeKeyExistsError,
    sanitize_run_id,
)


def _bar(symbol: str, d: dt.date, close: str, extracted_at: dt.datetime) -> EquityBar:
    c = Decimal(close)
    return EquityBar(
        symbol=symbol,
        trading_date=d,
        open_vnd=c,
        high_vnd=c + Decimal("500.00"),
        low_vnd=c - Decimal("500.00"),
        close_vnd=c,
        volume=1_000_000,
        source="dnse",
        extracted_at=extracted_at,
    )


def test_sanitize_run_id_charset_and_collision_resistance() -> None:
    rid1 = sanitize_run_id("scheduled__2026-12-04T11:00:00+00:00")
    rid2 = sanitize_run_id("a:b")
    rid3 = sanitize_run_id("a+b")
    assert rid1.replace("-", "").replace("_", "").isalnum()
    assert rid2 != rid3


@mock_aws
def test_lake_write_read_immutability_decimal_and_checksums() -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    lake = AppendOnlyParquetLake(s3_client=s3, bucket="vn-market-lake")
    lake.ensure_bucket()
    lake.ensure_bucket()  # idempotent

    t1 = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    run_id = "scheduled__2026-12-04T11:00:00+00:00"
    ing_date = dt.date(2026, 12, 4)

    # Empty batch -> None
    assert (
        lake.write_batch(
            "equity",
            [],
            run_id=run_id,
            run_type="daily",
            ingestion_date=ing_date,
            attempt=1,
        )
        is None
    )

    # Write part 0 and part 1 of attempt 1, plus FX dataset under same run_id
    key_eq_p0 = lake.write_batch(
        "equity",
        [_bar("FPT", dt.date(2026, 12, 4), "45100.00", t1)],
        run_id=run_id,
        run_type="daily",
        ingestion_date=ing_date,
        attempt=1,
        part=0,
    )
    key_eq_p1 = lake.write_batch(
        "equity",
        [_bar("VCB", dt.date(2026, 12, 4), "50000.00", t1)],
        run_id=run_id,
        run_type="daily",
        ingestion_date=ing_date,
        attempt=1,
        part=1,
    )
    key_fx = lake.write_batch(
        "fx",
        [
            FxRate(
                base_currency="USD",
                quote_currency="VND",
                rate_date=dt.date(2026, 12, 3),
                rate=Decimal("25985.123456"),
                source="yahoo_fx",
                extracted_at=t1,
            )
        ],
        run_id=run_id,
        run_type="daily",
        ingestion_date=ing_date,
        attempt=1,
        part=0,
    )
    assert key_eq_p0 is not None and key_eq_p1 is not None and key_fx is not None
    assert key_eq_p0 != key_eq_p1
    assert key_eq_p0.startswith(
        f"raw/equity/run_type=daily/ingestion_date=2026-12-04/run_id={sanitize_run_id(run_id)}/attempt=1/part-000.parquet"
    )

    # Rewriting exact key raises LakeKeyExistsError
    with pytest.raises(LakeKeyExistsError):
        lake.write_batch(
            "equity",
            [_bar("FPT", dt.date(2026, 12, 4), "45100.00", t1)],
            run_id=run_id,
            run_type="daily",
            ingestion_date=ing_date,
            attempt=1,
            part=0,
        )

    # Verify Arrow decimal128 is preserved in stored Parquet file
    raw_bytes = s3.get_object(Bucket="vn-market-lake", Key=key_eq_p0)["Body"].read()
    table = pq.read_table(pa.BufferReader(raw_bytes))
    assert pa.types.is_decimal(table.schema.field("close_vnd").type)

    # Write attempt 2; read_run must return attempt 2 rows with _part and _row_index
    t2 = dt.datetime(2026, 12, 4, 18, 30, tzinfo=TZ_ICT)
    lake.write_batch(
        "equity",
        [
            _bar("FPT", dt.date(2026, 12, 4), "45200.00", t2),
            _bar("HPG", dt.date(2026, 12, 4), "20100.00", t2),
        ],
        run_id=run_id,
        run_type="daily",
        ingestion_date=ing_date,
        attempt=2,
        part=0,
    )
    rows = lake.read_run("equity", run_type="daily", ingestion_date=ing_date, run_id=run_id)
    assert len(rows) == 2
    assert rows[0]["close_vnd"] == Decimal("45200.00")
    assert rows[0]["_part"] == 0 and rows[0]["_row_index"] == 0
    assert rows[1]["_part"] == 0 and rows[1]["_row_index"] == 1

    # Absent run returns []
    assert (
        lake.read_run("equity", run_type="daily", ingestion_date=ing_date, run_id="missing") == []
    )

    # Corrupt object bytes without updating sha256 metadata -> LakeChecksumError
    s3.put_object(
        Bucket="vn-market-lake",
        Key=key_fx,
        Body=b"corrupted-bytes",
        Metadata={"sha256": "0" * 64},
    )
    with pytest.raises(LakeChecksumError):
        lake.read_run("fx", run_type="daily", ingestion_date=ing_date, run_id=run_id)


@mock_aws
def test_read_dataset_history_sorts_deterministically_by_extracted_at() -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    lake = AppendOnlyParquetLake(s3_client=s3, bucket="vn-market-lake")
    lake.ensure_bucket()

    earlier = dt.datetime(2026, 12, 1, 18, 0, tzinfo=TZ_ICT)
    later = dt.datetime(2026, 12, 2, 18, 0, tzinfo=TZ_ICT)
    # Write later extracted_at under an alphabetically EARLIER S3 key (run_id="aaa")
    lake.write_batch(
        "equity",
        [_bar("FPT", dt.date(2026, 12, 1), "46000.00", later)],
        run_id="aaa",
        run_type="daily",
        ingestion_date=dt.date(2026, 12, 1),
        attempt=1,
    )
    lake.write_batch(
        "equity",
        [_bar("FPT", dt.date(2026, 12, 1), "45000.00", earlier)],
        run_id="zzz",
        run_type="daily",
        ingestion_date=dt.date(2026, 12, 2),
        attempt=1,
    )
    history = lake.read_dataset_history("equity", pk_fields=("symbol", "trading_date"))
    assert len(history) == 1
    assert history[0]["close_vnd"] == Decimal("46000.00")


@mock_aws
def test_lake_from_settings_and_nullable_company_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("S3_ENDPOINT_URL", "https://s3.amazonaws.com")
    monkeypatch.setenv("S3_BUCKET", "vn-market-lake")
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    settings = PipelineSettings(_env_file=None)
    lake = AppendOnlyParquetLake.from_settings(settings)
    lake.ensure_bucket()

    t1 = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    key = lake.write_batch(
        "profile",
        [
            CompanyProfile(
                symbol="FPT",
                name_vi="CTCP FPT",
                name_en=None,
                exchange_code="HOSE",
                icb_industry_code="572010",
                icb_industry_name="Tech",
                source="simplize",
                extracted_at=t1,
            )
        ],
        run_id="r1",
        run_type="daily",
        ingestion_date=dt.date(2026, 12, 4),
        attempt=1,
    )
    assert key is not None
    rows = lake.read_run(
        "profile", run_type="daily", ingestion_date=dt.date(2026, 12, 4), run_id="r1"
    )
    assert rows[0]["name_en"] is None
