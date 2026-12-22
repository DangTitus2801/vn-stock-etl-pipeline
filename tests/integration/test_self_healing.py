"""Integration tests for data-loss and stale-Gold scenarios around price revisions."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Sequence
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from vn_stock_etl import cli
from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import EquityBar
from vn_stock_etl.extractors.fixture import FixtureProvider
from vn_stock_etl.orchestration.dbt_runner import DbtRunnerError
from vn_stock_etl.testing import clear_lake

pytestmark = pytest.mark.integration

_REVISED = ("--fixture-scenario", "synthetic_price_revision_3pct")
_GOLD_VS_BRONZE = """
    SELECT count(*)
    FROM bronze_raw.raw_equity_ohlcv AS b
    FULL OUTER JOIN gold_marts.fct_daily_stock_metrics AS g
        ON b.symbol = g.symbol AND b.trading_date = g.trading_date
    WHERE coalesce(b.trading_date, g.trading_date) >= DATE '2023-12-01'
      AND b.close_vnd IS DISTINCT FROM g.close_adj_vnd
"""


@pytest.fixture
def run_window(
    warehouse: str, test_settings: PipelineSettings, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., int]:
    """Backfill to 2024-02-29, then return a helper that executes one daily window."""
    clear_lake(test_settings)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2023-12-01")

    def run(target: str, *extra: str) -> int:
        argv = ["run-window", "--run-id", f"heal-{target}", "--target-date", target]
        return cli.main([*argv, "--as-of", f"{target}T18:00:00+07:00", *extra])

    backfill = ("--mode", "backfill", "--start", "2023-06-01", "--end", "2024-02-29")
    assert run("2024-02-29", *backfill) == 0
    return run


def test_revision_found_by_a_rerun_of_an_old_date_keeps_newer_sessions(
    run_window: Callable[..., int], warehouse: str
) -> None:
    query = "SELECT count(*), max(trading_date) FROM {} WHERE symbol = 'FPT'"
    tables = ("bronze_raw.raw_equity_ohlcv", "gold_marts.fct_daily_stock_metrics")
    with psycopg.connect(warehouse) as conn:
        before = [conn.execute(query.format(t)).fetchone() for t in tables]
        closes = "SELECT close_vnd FROM bronze_raw.raw_equity_ohlcv WHERE symbol = 'FPT' LIMIT 1"
        first_close = conn.execute(closes).fetchone()

    # Bronze already holds 2024-02-29; the rerun only asks for data up to 2024-01-31.
    assert run_window("2024-01-31", "--mode", "daily", *_REVISED) == 0

    with psycopg.connect(warehouse) as conn:
        after = [conn.execute(query.format(t)).fetchone() for t in tables]
        assert after[0] is not None and before[0] is not None
        assert after[0][1] == dt.date(2024, 2, 29)
        assert after[0][0] >= before[0][0]
        assert after[1] == before[1]
        assert conn.execute(closes).fetchone() != first_close
        assert conn.execute(_GOLD_VS_BRONZE).fetchone() == (0,)


def test_gold_recovers_after_failing_on_the_day_a_revision_was_loaded(
    run_window: Callable[..., int], warehouse: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dbt = cli.run_dbt
    fetch_bars = FixtureProvider.fetch_equity_bars
    price_fields = ("open_vnd", "high_vnd", "low_vnd", "close_vnd")

    def restated(
        self: FixtureProvider, symbols: Sequence[str], start: dt.date, end: dt.date
    ) -> list[EquityBar]:
        factor, cent = Decimal("0.97"), Decimal("0.01")
        return [
            bar.model_copy(
                update={f: (getattr(bar, f) * factor).quantize(cent) for f in price_fields}
            )
            if bar.symbol == "FPT"
            else bar
            for bar in fetch_bars(self, symbols, start, end)
        ]

    # From now on the source reports every FPT price 3% lower, whatever range is requested
    monkeypatch.setattr(FixtureProvider, "fetch_equity_bars", restated)

    def fail_on_gold(subcommand: str, **kwargs: Any) -> None:
        if kwargs.get("select") == "tag:gold":
            raise DbtRunnerError("simulated Gold failure")
        run_dbt(subcommand, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(cli, "run_dbt", fail_on_gold)
        with pytest.raises(DbtRunnerError, match="simulated"):
            run_window("2024-03-01", "--mode", "daily")
    revision_runs = "SELECT DISTINCT run_id FROM bronze_raw.price_revision_log"
    with psycopg.connect(warehouse) as conn:
        stale = conn.execute(_GOLD_VS_BRONZE).fetchone()
        assert stale is not None and stale[0] > 0

    # The next run detects no revision, because Bronze already holds the restated prices
    assert run_window("2024-03-04", "--mode", "daily") == 0
    with psycopg.connect(warehouse) as conn:
        assert len(conn.execute(revision_runs).fetchall()) == 1
        assert conn.execute(_GOLD_VS_BRONZE).fetchone() == (0,)


def test_ticker_new_to_the_universe_gets_its_full_history(
    run_window: Callable[..., int], warehouse: str
) -> None:
    query = "SELECT count(*), min(trading_date) FROM gold_marts.fct_daily_stock_metrics"
    with psycopg.connect(warehouse, autocommit=True) as conn:
        expected = conn.execute(f"{query} WHERE symbol = 'LPB'").fetchone()
        assert expected is not None and expected[0] > 0
        for table in ("bronze_raw.raw_equity_ohlcv", "gold_staging.fct_daily_stock_metrics"):
            conn.execute(f"DELETE FROM {table} WHERE symbol = 'LPB'")

    assert run_window("2024-03-01", "--mode", "daily") == 0
    with psycopg.connect(warehouse) as conn:
        healed = conn.execute(f"{query} WHERE symbol = 'LPB'").fetchone()
        assert healed == (expected[0] + 1, expected[1])
