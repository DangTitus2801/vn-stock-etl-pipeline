"""Unit tests for Airflow target-date ICT resolution and calendar gate logic."""

from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytestmark = pytest.mark.airflow

_DAGS_DIR = os.getenv("DAGS_FOLDER", str(Path(__file__).resolve().parents[2] / "airflow" / "dags"))
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)


def test_resolve_ict_date_handles_utc_midnight_and_backfill_override() -> None:
    from vn_stock_pipeline import resolve_ict_date

    # 18:30 UTC is 01:30 ICT next calendar day
    utc_late = dt.datetime(2026, 12, 3, 18, 30, tzinfo=dt.UTC)
    assert resolve_ict_date("daily", "", utc_late, None) == "2026-12-04"

    # Daily mode ignores backfill end_date param
    assert resolve_ict_date("daily", "2024-01-31", utc_late, None) == "2026-12-04"

    # Backfill mode honors explicit end_date param
    assert resolve_ict_date("backfill", "2024-01-31", utc_late, None) == "2024-01-31"


def test_should_continue_after_calendar_gate() -> None:
    from vn_stock_pipeline import should_continue_after_calendar

    assert should_continue_after_calendar('{"status":"TRADING","equity_coverage":30}') is True
    assert should_continue_after_calendar('{"status":"HOLIDAY","equity_coverage":0}') is False
    assert should_continue_after_calendar('{"status":"NON_TRADING","equity_coverage":0}') is False

    with pytest.raises(ValueError):
        should_continue_after_calendar("")
