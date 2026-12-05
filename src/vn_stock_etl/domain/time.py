"""Timezone-aware timestamp conversions anchored to source market timezones."""

from __future__ import annotations

import datetime as dt
import zoneinfo

TZ_ICT = zoneinfo.ZoneInfo("Asia/Ho_Chi_Minh")
TZ_LONDON = zoneinfo.ZoneInfo("Europe/London")


def epoch_to_local_date(ts: int, tz: str) -> dt.date:
    """Convert a UNIX epoch timestamp (seconds) to a local calendar date in `tz`."""
    target_tz = zoneinfo.ZoneInfo(tz)
    return dt.datetime.fromtimestamp(ts, tz=dt.UTC).astimezone(target_tz).date()
