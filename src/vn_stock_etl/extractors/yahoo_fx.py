"""Yahoo Finance v8 chart provider for daily FX spot rates."""

from __future__ import annotations

import datetime as dt
import urllib.parse
from collections.abc import Callable, Sequence

from vn_stock_etl.domain.models import FxRate
from vn_stock_etl.domain.time import epoch_to_local_date
from vn_stock_etl.domain.units import to_decimal
from vn_stock_etl.extractors.protocols import HttpJsonClient

_BASE_URL = "https://query1.finance.yahoo.com/v8/finance/chart"
_PAIR_MAP: dict[str, tuple[str, str]] = {
    "USDVND=X": ("USD", "VND"),
    "EURVND=X": ("EUR", "VND"),
    "JPY=X": ("USD", "JPY"),
}


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class YahooFxProvider:
    """Fetches daily FX bars anchored to source exchangeTimezoneName (Europe/London)."""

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

    def fetch_fx_rates(
        self,
        pairs: Sequence[str],
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[FxRate]:
        p1 = int(dt.datetime.combine(start_date, dt.time(0, 0), tzinfo=dt.UTC).timestamp())
        p2 = int(
            dt.datetime.combine(
                end_date + dt.timedelta(days=1), dt.time(0, 0), tzinfo=dt.UTC
            ).timestamp()
        )
        extracted_at = self._clock()
        rates: list[FxRate] = []

        for pair in pairs:
            if pair not in _PAIR_MAP:
                raise ValueError(
                    f"Unsupported FX pair {pair!r}; expected one of {tuple(_PAIR_MAP)}"
                )
            base_ccy, quote_ccy = _PAIR_MAP[pair]
            url = f"{_BASE_URL}/{urllib.parse.quote(pair, safe='')}"
            payload = self._http.get_json(
                url,
                params={"period1": p1, "period2": p2, "interval": "1d"},
            )
            if not payload:
                continue
            chart_results = payload.get("chart", {}).get("result") or []
            if not chart_results:
                continue
            res = chart_results[0]
            tz_name = str(res.get("meta", {}).get("exchangeTimezoneName") or "Europe/London")
            timestamps = res.get("timestamp") or []
            closes = res.get("indicators", {}).get("quote", [{}])[0].get("close") or []

            seen_dates: set[dt.date] = set()
            for idx, ts in enumerate(timestamps):
                close_val = closes[idx] if idx < len(closes) else None
                if close_val is None or float(close_val) <= 0:
                    continue
                rate_date = epoch_to_local_date(int(ts), tz_name)
                if not (start_date <= rate_date <= end_date) or rate_date in seen_dates:
                    continue
                seen_dates.add(rate_date)
                rates.append(
                    FxRate(
                        base_currency=base_ccy,
                        quote_currency=quote_ccy,
                        rate_date=rate_date,
                        rate=to_decimal(close_val, places=6),
                        source="yahoo_fx",
                        extracted_at=extracted_at,
                    )
                )
        return rates
