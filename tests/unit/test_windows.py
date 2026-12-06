"""Unit tests for dynamic extraction window sizing (F10)."""

from __future__ import annotations

import datetime as dt

from vn_stock_etl.extractors.windows import extraction_window


def test_extraction_window_initial_daily_and_40_day_gap() -> None:
    warmup = dt.date(2022, 9, 7)
    target = dt.date(2026, 12, 4)

    # No data yet -> full warmup_start to target
    assert extraction_window(target, None, warmup) == (warmup, target)

    # Normal daily run (last_loaded = yesterday) -> 14-day overlap
    assert extraction_window(target, dt.date(2026, 12, 3), warmup) == (
        dt.date(2026, 11, 20),
        target,
    )

    # 40-day outage gap -> expands back to last_loaded + 1 - 14d
    assert extraction_window(target, dt.date(2026, 10, 25), warmup) == (
        dt.date(2026, 10, 12),
        target,
    )

    # Clamped at warmup_start
    assert extraction_window(dt.date(2022, 9, 10), dt.date(2022, 9, 8), warmup) == (
        warmup,
        dt.date(2022, 9, 10),
    )
