"""Integration test verifying cli rebuild-gold restores gold_marts from Silver/Bronze."""

from __future__ import annotations

import uuid

import psycopg
import pytest

from vn_stock_etl import cli

pytestmark = pytest.mark.integration


def test_rebuild_gold_restores_marts_without_reextracting(
    warehouse: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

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

    with psycopg.connect(warehouse, autocommit=True) as conn:
        expected_cnt = conn.execute(
            "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics"
        ).fetchone()
        conn.execute("DELETE FROM gold_marts.fct_daily_stock_metrics WHERE symbol = 'FPT'")
        wiped = conn.execute(
            "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics WHERE symbol = 'FPT'"
        ).fetchone()
        assert wiped == (0,)

    assert cli.main(["rebuild-gold", "--full-refresh"]) == 0

    with psycopg.connect(warehouse) as conn:
        restored_cnt = conn.execute(
            "SELECT count(*) FROM gold_marts.fct_daily_stock_metrics"
        ).fetchone()
        assert restored_cnt == expected_cnt
