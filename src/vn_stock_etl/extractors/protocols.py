"""Extractor protocols and shared polite HTTP JSON fetcher with Retry-After support."""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Sequence
from typing import Any, Protocol

import httpx
from tenacity import RetryCallState, retry, retry_if_exception, stop_after_attempt

from vn_stock_etl.domain.models import CompanyProfile, EquityBar, FxRate, IndexBar

USER_AGENT = "Mozilla/5.0 (compatible; vn-stock-etl/0.1)"
_RETRYABLE_CODES = frozenset({429, 500, 502, 503, 504})


class EquityBarProvider(Protocol):
    def fetch_equity_bars(
        self, symbols: Sequence[str], start_date: dt.date, end_date: dt.date
    ) -> list[EquityBar]: ...


class IndexBarProvider(Protocol):
    def fetch_index_bars(
        self, codes: Sequence[str], start_date: dt.date, end_date: dt.date
    ) -> list[IndexBar]: ...


class FxRateProvider(Protocol):
    def fetch_fx_rates(
        self, pairs: Sequence[str], start_date: dt.date, end_date: dt.date
    ) -> list[FxRate]: ...


class CompanyProfileProvider(Protocol):
    def fetch_company_profiles(self, symbols: Sequence[str]) -> list[CompanyProfile]: ...


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in _RETRYABLE_CODES
    return isinstance(exc, httpx.TransportError)


class HttpJsonClient:
    """Bounded-retry HTTP JSON client honoring pacing and Retry-After headers."""

    def __init__(
        self,
        *,
        pacing_seconds: float = 0.25,
        max_attempts: int = 4,
        retry_wait_seconds: float = 1.5,
        timeout_seconds: float = 20.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._pacing_seconds = pacing_seconds
        self._max_attempts = max_attempts
        self._retry_wait_seconds = retry_wait_seconds
        self._timeout_seconds = timeout_seconds
        self._external_client = client

    def _compute_wait(self, retry_state: RetryCallState) -> float:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        if isinstance(exc, httpx.HTTPStatusError):
            ra = exc.response.headers.get("Retry-After")
            if ra and ra.strip().isdigit():
                return min(float(ra.strip()), 30.0)
        attempt = int(retry_state.attempt_number)
        return float(min(self._retry_wait_seconds * (2 ** max(0, attempt - 1)), 30.0))

    def get_json(
        self,
        url: str,
        *,
        params: dict[str, str | int] | None = None,
        allow_404: bool = False,
    ) -> dict[str, Any] | None:
        """Fetch JSON payload with retry/backoff; optionally return None on 404."""

        @retry(
            retry=retry_if_exception(_is_retryable),
            stop=stop_after_attempt(self._max_attempts),
            wait=self._compute_wait,
            reraise=True,
        )
        def _do_get() -> dict[str, Any] | None:
            if self._pacing_seconds > 0:
                time.sleep(self._pacing_seconds)
            headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
            if self._external_client is not None:
                resp = self._external_client.get(url, params=params, headers=headers)
            else:
                with httpx.Client(timeout=self._timeout_seconds) as cli:
                    resp = cli.get(url, params=params, headers=headers)
            if allow_404 and resp.status_code == 404:
                return None
            resp.raise_for_status()
            return dict(resp.json())

        return _do_get()
