"""Integration test executing docs/lineage_query.sql across Bronze, Silver, and Gold."""

from __future__ import annotations

import uuid
from pathlib import Path

import psycopg
import pytest

from vn_stock_etl import cli

pytestmark = pytest.mark.integration


def test_lineage_query_traces_gold_to_bronze_and_revisions(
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
                f"lin-bf-{uuid.uuid4().hex[:8]}",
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

    # Ensure bronze_raw.price_revision_log table exists even without revisions or trigger 1
    assert (
        cli.main(
            [
                "run-window",
                "--run-id",
                f"lin-rev-{uuid.uuid4().hex[:8]}",
                "--mode",
                "daily",
                "--target-date",
                "2024-01-26",
                "--ingestion-date",
                "2024-01-26",
                "--as-of",
                "2024-01-26T18:00:00+07:00",
                "--fixture-scenario",
                "synthetic_price_revision_3pct",
            ]
        )
        == 0
    )

    query_sql = Path("docs/lineage_query.sql").read_text(encoding="utf-8")
    with psycopg.connect(warehouse) as conn:
        rows = conn.execute(query_sql).fetchall()
        assert len(rows) > 0
        # Verify revision-flagged rows for FPT exist
        revised_fpt = [r for r in rows if r[0] == "FPT" and r[12] is True]
        assert len(revised_fpt) > 0
        assert all(r[2] == r[11] for r in rows)  # gold_close_vnd == bronze_close_vnd
