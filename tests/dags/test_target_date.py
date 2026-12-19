"""Unit tests for Airflow target-date ICT resolution and calendar gate logic."""

from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow


def _ensure_dags_on_path() -> None:
    dags_dir = os.getenv(
        "DAGS_FOLDER", str(Path(__file__).resolve().parents[2] / "airflow" / "dags")
    )
    if dags_dir not in sys.path:
        sys.path.insert(0, dags_dir)


def test_resolve_ict_date_handles_utc_midnight_and_backfill_override() -> None:
    pytest.importorskip("airflow")
    _ensure_dags_on_path()
    from vn_stock_pipeline import resolve_ict_date

    # 18:30 UTC is 01:30 ICT next calendar day
    utc_late = dt.datetime(2026, 12, 3, 18, 30, tzinfo=dt.UTC)
    assert resolve_ict_date("daily", "", utc_late, None) == "2026-12-04"

    # Daily mode ignores backfill end_date param
    assert resolve_ict_date("daily", "2024-01-31", utc_late, None) == "2026-12-04"

    # Backfill mode honors explicit end_date param
    assert resolve_ict_date("backfill", "2024-01-31", utc_late, None) == "2024-01-31"


def test_resolve_ict_date_priority_chain() -> None:
    pytest.importorskip("airflow")
    _ensure_dags_on_path()
    from vn_stock_pipeline import resolve_ict_date

    interval_end = dt.datetime(2026, 12, 4, 11, 0, tzinfo=dt.UTC)  # 18:00 ICT Fri
    logical = dt.datetime(2026, 12, 2, 11, 0, tzinfo=dt.UTC)
    run_after = dt.datetime(2026, 12, 1, 11, 0, tzinfo=dt.UTC)
    now_ict = dt.datetime(2026, 11, 30, 9, 0, tzinfo=dt.UTC)

    # 1. params.target_date wins in both modes, even over backfill end_date
    for mode in ("daily", "backfill"):
        assert (
            resolve_ict_date(
                mode, "2024-01-31", interval_end, logical, target_date_param="2025-06-02"
            )
            == "2025-06-02"
        )
    # 2. data_interval_end before logical_date
    assert resolve_ict_date("daily", "", interval_end, logical) == "2026-12-04"
    # 3. logical_date when no data interval
    assert resolve_ict_date("daily", "", None, logical) == "2026-12-02"
    # 4. dag_run.run_after when neither is set (manual Airflow 3 runs)
    assert resolve_ict_date("daily", "", None, None, run_after=run_after) == "2026-12-01"
    # 5. now (ICT) as last resort; blank target_date is ignored
    assert (
        resolve_ict_date("daily", "", None, None, target_date_param="  ", now_ict=now_ict)
        == "2026-11-30"
    )


def test_should_continue_after_calendar_gate() -> None:
    pytest.importorskip("airflow")
    _ensure_dags_on_path()
    from vn_stock_pipeline import should_continue_after_calendar

    assert should_continue_after_calendar('{"status":"TRADING","equity_coverage":30}') is True
    assert should_continue_after_calendar('{"status":"HOLIDAY","equity_coverage":0}') is False
    assert should_continue_after_calendar('{"status":"NON_TRADING","equity_coverage":0}') is False

    with pytest.raises(ValueError):
        should_continue_after_calendar("")
