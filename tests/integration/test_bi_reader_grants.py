"""Integration tests verifying least-privilege grants for bi_reader."""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import psycopg
import pytest

from vn_stock_etl import cli

pytestmark = pytest.mark.integration


def _dsn_pair() -> tuple[str, str]:
    writer_pw = os.getenv("ETL_WRITER_PASSWORD", "")
    reader_pw = os.getenv("BI_READER_PASSWORD", "")
    env_file = Path(".env")
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("ETL_WRITER_PASSWORD=") and not writer_pw:
                writer_pw = line.split("=", 1)[1].strip()
            if line.startswith("BI_READER_PASSWORD=") and not reader_pw:
                reader_pw = line.split("=", 1)[1].strip()
    writer_dsn = (
        os.getenv("PG_DSN") or f"postgresql://etl_writer:{writer_pw}@127.0.0.1:5432/vn_market_dw"
    )
    reader_dsn = f"postgresql://bi_reader:{reader_pw}@127.0.0.1:5432/vn_market_dw"
    os.environ.setdefault("PG_HOST", "127.0.0.1")
    os.environ.setdefault("PG_PORT", "5432")
    os.environ.setdefault("PG_USER", "etl_writer")
    os.environ["ETL_WRITER_PASSWORD"] = writer_pw
    os.environ.setdefault("PG_DATABASE", "vn_market_dw")
    os.environ["PG_DSN"] = writer_dsn
    os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:8333")
    return writer_dsn, reader_dsn


def _reset_dw(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        for schema in (
            "bronze_raw",
            "silver_stg",
            "snapshots",
            "silver_int",
            "gold_staging",
            "gold_marts",
        ):
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.execute(f"CREATE SCHEMA {schema} AUTHORIZATION etl_writer")
        conn.execute("GRANT USAGE ON SCHEMA gold_marts TO bi_reader")
        conn.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA gold_marts "
            "GRANT SELECT ON TABLES TO bi_reader"
        )


def test_bi_reader_has_readonly_gold_marts_access_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer_dsn, reader_dsn = _dsn_pair()
    _reset_dw(writer_dsn)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

    try:
        assert (
            cli.main(
                [
                    "run-window",
                    "--run-id",
                    f"bi-{uuid.uuid4().hex[:8]}",
                    "--mode",
                    "backfill",
                    "--start",
                    "2024-01-02",
                    "--end",
                    "2024-01-19",
                    "--ingestion-date",
                    "2024-01-19",
                    "--as-of",
                    "2024-01-19T18:00:00+07:00",
                ]
            )
            == 0
        )

        with psycopg.connect(reader_dsn) as conn:
            cnt = conn.execute("SELECT count(*) FROM gold_marts.fct_daily_stock_metrics").fetchone()
            assert cnt is not None and cnt[0] > 0

            for forbidden in (
                "SELECT count(*) FROM bronze_raw.raw_equity_ohlcv",
                "SELECT count(*) FROM silver_stg.stg_equity_ohlcv",
                "SELECT count(*) FROM silver_int.int_trading_calendar",
                "SELECT count(*) FROM gold_staging.fct_daily_stock_metrics",
                "DELETE FROM gold_marts.fct_daily_stock_metrics WHERE false",
            ):
                with (
                    pytest.raises(psycopg.errors.InsufficientPrivilege),
                    conn.transaction(),
                ):
                    conn.execute(forbidden)
    finally:
        _reset_dw(writer_dsn)
