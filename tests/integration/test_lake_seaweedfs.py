"""Integration test against real SeaweedFS S3 verifying IfNoneMatch and SHA-256."""

from __future__ import annotations

import datetime as dt
import os
import uuid
from decimal import Decimal
from pathlib import Path

import boto3
import pytest
from botocore.config import Config

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import EquityBar
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.storage.lake import (
    AppendOnlyParquetLake,
    LakeChecksumError,
    LakeKeyExistsError,
)

pytestmark = pytest.mark.integration


def _settings_for_seaweed() -> PipelineSettings:
    env_file = Path(".env")
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"'))
    os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:8333")
    os.environ.setdefault("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    return PipelineSettings()


def test_seaweedfs_append_only_if_none_match_and_checksum_roundtrip() -> None:
    settings = _settings_for_seaweed()
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key.get_secret_value(),
        aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    lake = AppendOnlyParquetLake(s3_client=s3, bucket=settings.s3_bucket)
    lake.ensure_bucket()

    rid = f"sw-test-{uuid.uuid4().hex[:8]}"
    ing_date = dt.date(2026, 12, 4)
    bar = EquityBar(
        symbol="FPT",
        trading_date=dt.date(2026, 12, 4),
        open_vnd=Decimal("96000.00"),
        high_vnd=Decimal("98000.00"),
        low_vnd=Decimal("95000.00"),
        close_vnd=Decimal("97500.00"),
        volume=1_234_567,
        source="fixture",
        extracted_at=dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT),
    )

    key = lake.write_batch(
        "equity",
        [bar],
        run_id=rid,
        run_type="daily",
        ingestion_date=ing_date,
        attempt=1,
        part=0,
    )
    assert key is not None

    try:
        with pytest.raises(LakeKeyExistsError):
            lake.write_batch(
                "equity",
                [bar],
                run_id=rid,
                run_type="daily",
                ingestion_date=ing_date,
                attempt=1,
                part=0,
            )

        rows = lake.read_run("equity", run_type="daily", ingestion_date=ing_date, run_id=rid)
        assert len(rows) == 1
        assert rows[0]["symbol"] == "FPT"
        assert rows[0]["close_vnd"] == Decimal("97500.00")

        # Tamper metadata sha256 using S3 copy_object and verify LakeChecksumError triggers
        s3.copy_object(
            Bucket=settings.s3_bucket,
            CopySource={"Bucket": settings.s3_bucket, "Key": key},
            Key=key,
            Metadata={"sha256": "0" * 64},
            MetadataDirective="REPLACE",
        )
        with pytest.raises(LakeChecksumError):
            lake.read_run("equity", run_type="daily", ingestion_date=ing_date, run_id=rid)
    finally:
        s3.delete_object(Bucket=settings.s3_bucket, Key=key)
