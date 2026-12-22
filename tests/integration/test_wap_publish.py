"""Integration tests for atomic Write-Audit-Publish rollback on schema drift."""

from __future__ import annotations

import datetime as dt
import uuid

import psycopg
import pytest

from vn_stock_etl import cli
from vn_stock_etl.publish import GOLD_TABLES, SchemaDriftError, publish_gold

pytestmark = pytest.mark.integration


def test_wap_publish_rolls_back_all_tables_on_schema_drift(
    warehouse: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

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
    with psycopg.connect(warehouse) as conn:
        idx_defs = [
            str(r[0])
            for r in conn.execute(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = 'gold_marts' AND tablename = 'fct_daily_stock_metrics'"
            ).fetchall()
        ]
    assert any("UNIQUE" in d and "(symbol, trading_date)" in d for d in idx_defs), idx_defs

    # Introduce schema drift on fct_daily_stock_metrics and sentinel edit on dim_dates
    with psycopg.connect(warehouse, autocommit=True) as conn:
        conn.execute(
            "ALTER TABLE gold_marts.fct_daily_stock_metrics "
            "ALTER COLUMN close_adj_vnd TYPE double precision"
        )
        conn.execute("DELETE FROM gold_marts.dim_dates WHERE is_weekend = TRUE")
        before_dates = conn.execute("SELECT count(*) FROM gold_marts.dim_dates").fetchone()

    with pytest.raises(SchemaDriftError, match="Schema drift detected"):
        publish_gold(warehouse, tables=GOLD_TABLES)

    # Atomic rollback keeps dim_dates deletion unapplied when drift fails publish
    with psycopg.connect(warehouse) as conn:
        after_dates = conn.execute("SELECT count(*) FROM gold_marts.dim_dates").fetchone()
        assert after_dates == before_dates
