"""Simplize API provider for VN30 corporate profile snapshots."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Sequence

from vn_stock_etl.domain.models import CompanyProfile
from vn_stock_etl.extractors.protocols import HttpJsonClient

_BASE_URL = "https://api2.simplize.vn/api/company/summary"


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class SimplizeProvider:
    """Fetches current company profile snapshots projecting only allowlisted fields."""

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

    def fetch_company_profiles(self, symbols: Sequence[str]) -> list[CompanyProfile]:
        extracted_at = self._clock()
        profiles: list[CompanyProfile] = []
        for sym in symbols:
            clean_sym = sym.strip().upper()
            payload = self._http.get_json(f"{_BASE_URL}/{clean_sym}", allow_404=True)
            if not payload:
                continue
            data = payload.get("data")
            if not isinstance(data, dict):
                continue
            profiles.append(
                CompanyProfile(
                    symbol=str(data.get("ticker") or clean_sym),
                    name_vi=data.get("nameVi"),
                    name_en=data.get("nameEn"),
                    exchange_code=data.get("stockExchange"),
                    icb_industry_code=data.get("bcIndustryGroupCode"),
                    icb_industry_name=data.get("industryActivity"),
                    source="simplize",
                    extracted_at=extracted_at,
                )
            )
        return profiles
