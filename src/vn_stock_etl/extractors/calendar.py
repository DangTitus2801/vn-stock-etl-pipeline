"""Trading calendar classification and holiday seed loader (F7)."""

from __future__ import annotations

import csv
import datetime as dt
from collections.abc import Sequence
from enum import Enum
from pathlib import Path

from vn_stock_etl.domain.models import EquityBar, IndexBar


class TradingDayStatus(Enum):
    """Classification of a target calendar date for daily pipeline execution."""

    TRADING = "TRADING"
    HOLIDAY = "HOLIDAY"
    NON_TRADING = "NON_TRADING"
    MISSING_DATA = "MISSING_DATA"
    LOW_COVERAGE = "LOW_COVERAGE"


def load_holidays_from_csv(path: Path) -> set[dt.date]:
    """Load market holiday dates from a CSV seed; return empty set if absent."""
    if not path.is_file():
        return set()
    holidays: set[dt.date] = set()
    with path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            raw = (row.get("holiday_date") or "").strip()
            if raw:
                holidays.add(dt.date.fromisoformat(raw))
    return holidays


def classify_trading_day(
    d: dt.date,
    index_bars: Sequence[IndexBar],
    equity_bars: Sequence[EquityBar],
    holidays: set[dt.date],
    min_coverage: int,
) -> TradingDayStatus:
    """Classify date `d`: weekend -> holiday -> missing VNINDEX -> coverage -> trading."""
    if d.weekday() >= 5:
        return TradingDayStatus.NON_TRADING
    if d in holidays:
        return TradingDayStatus.HOLIDAY
    has_index = any(bar.trading_date == d for bar in index_bars)
    if not has_index:
        return TradingDayStatus.MISSING_DATA
    covered_symbols = {bar.symbol for bar in equity_bars if bar.trading_date == d}
    if len(covered_symbols) < min_coverage:
        return TradingDayStatus.LOW_COVERAGE
    return TradingDayStatus.TRADING
