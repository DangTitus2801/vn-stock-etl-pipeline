"""Integration test verifying full disaster recovery from S3 Parquet lake."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import psycopg
import pytest

from vn_stock_etl import cli
from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import CompanyProfile
from vn_stock_etl.extractors.fixture import FixtureProvider
from vn_stock_etl.testing import clear_lake, reset_warehouse

pytestmark = pytest.mark.integration

_STATE_QUERIES = {
    "gold": "SELECT count(*), sum(close_adj_vnd) FROM gold_marts.fct_daily_stock_metrics",
    "scd2": (
        "SELECT symbol, company_name_en, observed_from_date, observed_to_date, is_current "
        "FROM gold_marts.dim_companies ORDER BY symbol, observed_from_date"
    ),
    "revisions": (
        "SELECT symbol, trading_date, run_id, old_close_vnd, new_close_vnd, rel_diff, detected_at "
        "FROM bronze_raw.price_revision_log ORDER BY symbol, trading_date, run_id"
    ),
}


def _warehouse_state(dsn: str) -> dict[str, list[tuple[Any, ...]]]:
    with psycopg.connect(dsn) as conn:
        return {name: conn.execute(query).fetchall() for name, query in _STATE_QUERIES.items()}


def test_rebuild_from_lake_restores_gold_scd2_and_revision_log(
    warehouse: str,
    test_settings: PipelineSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_lake(test_settings)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

    def run(target: str, *extra: str) -> None:
        argv = ["run-window", "--run-id", f"rfl-{target}", "--target-date", target]
        assert cli.main([*argv, "--as-of", f"{target}T18:00:00+07:00", *extra]) == 0

    run("2024-01-26", "--mode", "backfill", "--start", "2024-01-02", "--end", "2024-01-26")

    # The next day VCB is renamed and FPT history is restated by -3%
    fetch_profiles = FixtureProvider.fetch_company_profiles

    def renamed(self: FixtureProvider, symbols: Sequence[str]) -> list[CompanyProfile]:
        return [
            p.model_copy(update={"name_en": "Renamed Bank"}) if p.symbol == "VCB" else p
            for p in fetch_profiles(self, symbols)
        ]

    monkeypatch.setattr(FixtureProvider, "fetch_company_profiles", renamed)
    run("2024-01-29", "--mode", "daily", "--fixture-scenario", "synthetic_price_revision_3pct")

    before = _warehouse_state(warehouse)
    assert len(before["scd2"]) == 37
    assert len(before["revisions"]) > 0

    # Disaster wipe of the entire warehouse, then replay from the lake only
    reset_warehouse(test_settings)
    assert cli.main(["rebuild-from-lake", "--run-id", "replay-1"]) == 0
    assert _warehouse_state(warehouse) == before
