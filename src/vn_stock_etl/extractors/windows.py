"""Extraction date window sizing with 14-day overlap and outage recovery (F10)."""

from __future__ import annotations

import datetime as dt


def extraction_window(
    target: dt.date,
    last_loaded: dt.date | None,
    warmup_start: dt.date,
    overlap_days: int = 14,
) -> tuple[dt.date, dt.date]:
    """Compute inclusive `[start, target]` window aligned with Gold's 14-day recompute."""
    if last_loaded is None:
        return (warmup_start, target)
    anchor = min(target, last_loaded + dt.timedelta(days=1))
    start = max(warmup_start, anchor - dt.timedelta(days=overlap_days))
    return (start, target)
