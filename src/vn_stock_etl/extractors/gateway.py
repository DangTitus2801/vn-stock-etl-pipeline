"""Deep gateway module encapsulating live vs fixture market providers."""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import CompanyProfile, EquityBar, FxRate, IndexBar
from vn_stock_etl.extractors.calendar import load_holidays_from_csv
from vn_stock_etl.extractors.dnse import DnseProvider
from vn_stock_etl.extractors.fixture import FixtureProvider
from vn_stock_etl.extractors.protocols import (
    CompanyProfileProvider,
    EquityBarProvider,
    FxRateProvider,
    IndexBarProvider,
)
from vn_stock_etl.extractors.simplize import SimplizeProvider
from vn_stock_etl.extractors.yahoo_fx import YahooFxProvider


class MarketDataGateway:
    """Single clean seam for extracting equity, index, FX, and company profile data."""

    def __init__(
        self,
        *,
        equity_provider: EquityBarProvider,
        index_provider: IndexBarProvider,
        fx_provider: FxRateProvider,
        profile_provider: CompanyProfileProvider,
    ) -> None:
        self._equity_provider = equity_provider
        self._index_provider = index_provider
        self._fx_provider = fx_provider
        self._profile_provider = profile_provider

    @classmethod
    def from_settings(
        cls,
        settings: PipelineSettings,
        *,
        as_of: dt.datetime | None = None,
        scenario: Literal["baseline", "synthetic_price_revision_3pct"] = "baseline",
        holidays_path: Path = Path("dbt_vn_stock/seeds/vn_market_holidays.csv"),
        fx_min_date: dt.date | None = None,
    ) -> MarketDataGateway:
        """Build a live or fixture gateway explicitly from settings (no silent fallback)."""
        if settings.data_source_mode == "fixture":
            holidays = load_holidays_from_csv(holidays_path)
            fx_provider = FixtureProvider(
                symbols=settings.vn30_symbols,
                holidays=holidays,
                as_of=as_of,
                scenario=scenario,
                fx_min_date=fx_min_date,
            )
            return cls(
                equity_provider=fx_provider,
                index_provider=fx_provider,
                fx_provider=fx_provider,
                profile_provider=fx_provider,
            )

        dnse = DnseProvider()
        return cls(
            equity_provider=dnse,
            index_provider=dnse,
            fx_provider=YahooFxProvider(),
            profile_provider=SimplizeProvider(),
        )

    def equity(self, symbols: Sequence[str], start: dt.date, end: dt.date) -> list[EquityBar]:
        return self._equity_provider.fetch_equity_bars(symbols, start, end)

    def index(self, codes: Sequence[str], start: dt.date, end: dt.date) -> list[IndexBar]:
        return self._index_provider.fetch_index_bars(codes, start, end)

    def fx(self, pairs: Sequence[str], start: dt.date, end: dt.date) -> list[FxRate]:
        return self._fx_provider.fetch_fx_rates(pairs, start, end)

    def profiles(self, symbols: Sequence[str]) -> list[CompanyProfile]:
        return self._profile_provider.fetch_company_profiles(symbols)
