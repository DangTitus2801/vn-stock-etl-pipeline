"""Integration test verifying cli rebuild-gold restores gold_marts from Silver/Bronze."""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import psycopg
import pytest

from vn_stock_etl import cli

pytestmark = pytest.mark.integration


def _configure_env() -> str:
    pw = os.getenv("ETL_WRITER_PASSWORD", "")
    env_file = Path(".env")
    if env_file.is_file() and not pw:
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("ETL_WRITER_PASSWORD="):
                pw = line.split("=", 1)[1].strip()
    dsn = os.getenv("PG_DSN") or f"postgresql://etl_writer:{pw}@127.0.0.1:5432/vn_market_dw"
    os.environ.setdefault("PG_HOST", "127.0.0.1")
    os.environ.setdefault("PG_PORT", "5432")
    os.environ.setdefault("PG_USER", "etl_writer")
    os.environ["ETL_WRITER_PASSWORD"] = pw
    os.environ.setdefault("PG_DATABASE", "vn_market_dw")
    os.environ["PG_DSN"] = dsn
    os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:8333")
    return dsn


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


def test_rebuild_gold_restores_marts_without_reextracting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn = _configure_env()
    _reset_dw(dsn)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

    try:
        assert (
            cli.main(
                [
                    "run-window",
                    "--run-id",
                    f"rg-{uuid.uuid4().hex[:8]}",
                    "--mode",
                    "backfill",
                    "--start",
                    "2024-01-02",
                    "--end",
                    "2024-01-25",
                    "--ingestion-date",
                    "2024-01-25",
                    "--as-of",
                    "2024-01-25T18:00:00+07:00",
                ]
            )
            == 0
        )

        with psycopg.connect(dsn, autocommit=True) as conn:
            expected_cnt = conn.execute(
                "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics"
            ).fetchone()
            conn.execute("DELETE FROM gold_marts.fct_daily_stock_metrics WHERE symbol = 'FPT'")
            wiped = conn.execute(
                "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics WHERE symbol = 'FPT'"
            ).fetchone()
            assert wiped == (0,)

        assert cli.main(["rebuild-gold", "--full-refresh"]) == 0

        with psycopg.connect(dsn) as conn:
            restored_cnt = conn.execute(
                "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics"
            ).fetchone()
            assert restored_cnt == expected_cnt
    finally:
        _reset_dw(dsn)
