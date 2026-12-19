"""Integration tests for atomic Write-Audit-Publish rollback on schema drift."""

from __future__ import annotations

import datetime as dt
import os
import uuid
from pathlib import Path

import psycopg
import pytest

from vn_stock_etl import cli
from vn_stock_etl.publish import GOLD_TABLES, SchemaDriftError, publish_gold

pytestmark = pytest.mark.integration


def _pg_env() -> tuple[str, str]:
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
    return dsn, pw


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


def test_wap_publish_rolls_back_all_tables_on_schema_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn, _ = _pg_env()
    _reset_dw(dsn)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")
    monkeypatch.setenv("S3_ENDPOINT_URL", os.getenv("S3_ENDPOINT_URL", "http://127.0.0.1:8333"))

    try:
        rid = f"wap-{uuid.uuid4().hex[:8]}"
        assert (
            cli.main(
                [
                    "run-window",
                    "--run-id",
                    rid,
                    "--mode",
                    "backfill",
                    "--start",
                    "2024-01-02",
                    "--end",
                    "2024-01-19",
                    "--ingestion-date",
                    dt.date(2024, 1, 19).isoformat(),
                    "--as-of",
                    "2024-01-19T18:00:00+07:00",
                ]
            )
            == 0
        )

        # INCLUDING ALL copies the dbt-declared unique (symbol, trading_date) index into gold_marts
        with psycopg.connect(dsn) as conn:
            idx_defs = [
                str(r[0])
                for r in conn.execute(
                    "SELECT indexdef FROM pg_indexes "
                    "WHERE schemaname = 'gold_marts' AND tablename = 'fct_daily_stock_metrics'"
                ).fetchall()
            ]
        assert any("UNIQUE" in d and "(symbol, trading_date)" in d for d in idx_defs), idx_defs

        # Introduce schema drift on fct_daily_stock_metrics and sentinel edit on dim_dates
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(
                "ALTER TABLE gold_marts.fct_daily_stock_metrics "
                "ALTER COLUMN close_adj_vnd TYPE double precision"
            )
            conn.execute("DELETE FROM gold_marts.dim_dates WHERE is_weekend = TRUE")
            before_dates = conn.execute("SELECT count(*) FROM gold_marts.dim_dates").fetchone()

        with pytest.raises(SchemaDriftError, match="Schema drift detected"):
            publish_gold(dsn, tables=GOLD_TABLES)

        # Atomic rollback keeps dim_dates deletion unapplied when drift fails publish
        with psycopg.connect(dsn) as conn:
            after_dates = conn.execute("SELECT count(*) FROM gold_marts.dim_dates").fetchone()
            assert after_dates == before_dates
    finally:
        _reset_dw(dsn)
