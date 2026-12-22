"""Unit tests for trading calendar classification (F7)."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import pytest

from vn_stock_etl import cli
from vn_stock_etl.domain.models import EquityBar, IndexBar
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.extractors.calendar import (
    TradingDayStatus,
    classify_trading_day,
    load_holidays_from_csv,
)


def _make_index(d: dt.date) -> IndexBar:
    return IndexBar(
        index_code="VNINDEX",
        trading_date=d,
        open_points=Decimal("1200.00"),
        high_points=Decimal("1210.00"),
        low_points=Decimal("1195.00"),
        close_points=Decimal("1205.00"),
        volume=1000000,
        source="dnse",
        extracted_at=dt.datetime(d.year, d.month, d.day, 18, 0, tzinfo=TZ_ICT),
    )


def _make_equity(sym: str, d: dt.date) -> EquityBar:
    return EquityBar(
        symbol=sym,
        trading_date=d,
        open_vnd=Decimal("50000.00"),
        high_vnd=Decimal("51000.00"),
        low_vnd=Decimal("49500.00"),
        close_vnd=Decimal("50500.00"),
        volume=100000,
        source="dnse",
        extracted_at=dt.datetime(d.year, d.month, d.day, 18, 0, tzinfo=TZ_ICT),
    )


def test_classify_trading_day_f7_all_statuses() -> None:
    holidays = {dt.date(2026, 9, 2)}  # Wednesday holiday

    # Weekend
    assert classify_trading_day(dt.date(2026, 12, 5), [], [], holidays, 27) == (
        TradingDayStatus.NON_TRADING
    )
    assert classify_trading_day(dt.date(2026, 12, 6), [], [], holidays, 27) == (
        TradingDayStatus.NON_TRADING
    )

    # Seed holiday
    assert classify_trading_day(dt.date(2026, 9, 2), [], [], holidays, 27) == (
        TradingDayStatus.HOLIDAY
    )

    # Weekday missing VNINDEX
    weekday = dt.date(2026, 12, 2)
    assert classify_trading_day(weekday, [], [_make_equity("FPT", weekday)], holidays, 27) == (
        TradingDayStatus.MISSING_DATA
    )

    # Low coverage (< 27/30)
    idx = [_make_index(weekday)]
    low_eq = [_make_equity(f"S{i:02d}", weekday) for i in range(10)]
    assert classify_trading_day(weekday, idx, low_eq, holidays, 27) == (
        TradingDayStatus.LOW_COVERAGE
    )

    # Halted ticker (29/30 >= 27) -> TRADING
    ok_eq = [_make_equity(f"S{i:02d}", weekday) for i in range(29)]
    assert classify_trading_day(weekday, idx, ok_eq, holidays, 27) == TradingDayStatus.TRADING


def test_cli_check_calendar_backfill_weekend_holiday_and_trading(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("S3_ACCESS_KEY", "a")
    monkeypatch.setenv("S3_SECRET_KEY", "b")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")

    holidays_csv = tmp_path / "holidays.csv"
    holidays_csv.write_text("holiday_date,name,source_note\n2024-01-01,New Year,test\n", "utf-8")
    assert load_holidays_from_csv(holidays_csv) == {dt.date(2024, 1, 1)}

    assert cli.main(["check-calendar", "--mode", "backfill", "--target-date", "2024-01-06"]) == 0
    out_bf = json.loads(capsys.readouterr().out.strip())
    assert out_bf["status"] == "TRADING"

    assert (
        cli.main(
            [
                "check-calendar",
                "--mode",
                "daily",
                "--target-date",
                "2024-01-06",
                "--holidays-path",
                str(holidays_csv),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out.strip()) == {
        "status": "NON_TRADING",
        "equity_coverage": 0,
    }

    assert (
        cli.main(
            [
                "check-calendar",
                "--mode",
                "daily",
                "--target-date",
                "2024-01-01",
                "--holidays-path",
                str(holidays_csv),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out.strip()) == {
        "status": "HOLIDAY",
        "equity_coverage": 0,
    }

    assert (
        cli.main(
            [
                "check-calendar",
                "--mode",
                "daily",
                "--target-date",
                "2024-01-02",
                "--holidays-path",
                str(holidays_csv),
            ]
        )
        == 0
    )
    out_tr = json.loads(capsys.readouterr().out.strip())
    # VPL and TCX were not listed yet
    assert out_tr == {"status": "TRADING", "equity_coverage": 34}
