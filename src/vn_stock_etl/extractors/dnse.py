"""DNSE Entrade Chart API provider for VN30 equities and VNINDEX."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Sequence
from typing import Any

from vn_stock_etl.domain.models import EquityBar, IndexBar
from vn_stock_etl.domain.time import TZ_ICT, epoch_to_local_date
from vn_stock_etl.domain.units import dnse_price_to_vnd, to_decimal
from vn_stock_etl.extractors.protocols import HttpJsonClient

_BASE_URL = "https://services.entrade.com.vn/chart-api/v2/ohlcs"


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _date_bounds_epoch_ict(start_date: dt.date, end_date: dt.date) -> tuple[int, int]:
    start_dt = dt.datetime.combine(start_date, dt.time(0, 0, 0), tzinfo=TZ_ICT)
    end_dt = dt.datetime.combine(end_date, dt.time(23, 59, 59), tzinfo=TZ_ICT)
    return int(start_dt.timestamp()), int(end_dt.timestamp())


class DnseProvider:
    """Fetches daily adjusted equity OHLCV and index OHLCV from DNSE."""

    def __init__(
        self,
        *,
        pacing_seconds: float = 0.25,
        max_attempts: int = 4,
        retry_wait_seconds: float = 1.5,
        clock: Callable[[], dt.datetime] = _utc_now,
    ) -> None:
        self._http = HttpJsonClient(
            pacing_seconds=pacing_seconds,
            max_attempts=max_attempts,
            retry_wait_seconds=retry_wait_seconds,
        )
        self._clock = clock

    def _fetch_paginated(
        self,
        kind: str,
        symbol: str,
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[dict[str, Any]]:
        frm, to_ts = _date_bounds_epoch_ict(start_date, end_date)
        cursor = frm
        raw_rows: list[dict[str, Any]] = []
        seen_ts: set[int] = set()

        while cursor <= to_ts:
            payload = self._http.get_json(
                f"{_BASE_URL}/{kind}",
                params={
                    "from": cursor,
                    "to": to_ts,
                    "symbol": symbol,
                    "resolution": "1D",
                },
            )
            if not payload:
                break
            ts_list = payload.get("t") or []
            if not ts_list:
                break
            opens = payload["o"]
            highs = payload["h"]
            lows = payload["l"]
            closes = payload["c"]
            vols = payload["v"]
            for idx, ts in enumerate(ts_list):
                if ts in seen_ts:
                    continue
                seen_ts.add(ts)
                raw_rows.append(
                    {
                        "t": int(ts),
                        "o": opens[idx],
                        "h": highs[idx],
                        "l": lows[idx],
                        "c": closes[idx],
                        "v": int(vols[idx]),
                    }
                )
            next_time = int(payload.get("nextTime") or 0)
            if next_time <= 0 or next_time <= cursor or next_time > to_ts:
                break
            cursor = next_time
        return raw_rows

    def fetch_equity_bars(
        self,
        symbols: Sequence[str],
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[EquityBar]:
        bars: list[EquityBar] = []
        extracted_at = self._clock()
        for sym in symbols:
            clean_sym = sym.strip().upper()
            for row in self._fetch_paginated("stock", clean_sym, start_date, end_date):
                trading_date = epoch_to_local_date(row["t"], "Asia/Ho_Chi_Minh")
                if not (start_date <= trading_date <= end_date):
                    continue
                bars.append(
                    EquityBar(
                        symbol=clean_sym,
                        trading_date=trading_date,
                        open_vnd=dnse_price_to_vnd(row["o"]),
                        high_vnd=dnse_price_to_vnd(row["h"]),
                        low_vnd=dnse_price_to_vnd(row["l"]),
                        close_vnd=dnse_price_to_vnd(row["c"]),
                        volume=row["v"],
                        source="dnse",
                        extracted_at=extracted_at,
                    )
                )
        return bars

    def fetch_index_bars(
        self,
        codes: Sequence[str],
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[IndexBar]:
        bars: list[IndexBar] = []
        extracted_at = self._clock()
        for code in codes:
            clean_code = code.strip().upper()
            for row in self._fetch_paginated("index", clean_code, start_date, end_date):
                trading_date = epoch_to_local_date(row["t"], "Asia/Ho_Chi_Minh")
                if not (start_date <= trading_date <= end_date):
                    continue
                bars.append(
                    IndexBar(
                        index_code=clean_code,
                        trading_date=trading_date,
                        open_points=to_decimal(row["o"], places=2),
                        high_points=to_decimal(row["h"], places=2),
                        low_points=to_decimal(row["l"], places=2),
                        close_points=to_decimal(row["c"], places=2),
                        volume=row["v"],
                        source="dnse",
                        extracted_at=extracted_at,
                    )
                )
        return bars
