"""Deterministic fixture market provider for offline CI and tests."""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal

from vn_stock_etl.domain.models import CompanyProfile, EquityBar, FxRate, IndexBar
from vn_stock_etl.domain.time import TZ_ICT

_HALT_START = dt.date(2024, 1, 15)
_FLAT_CANDLE_DATE = dt.date(2024, 1, 10)
# The live VNINDEX feed misses whole sessions now and then (e.g. 2024-08-12).
_INDEX_GAP_DATE = dt.date(2023, 12, 20)
_LISTING_DATES = {"VPL": dt.date(2025, 5, 13), "TCX": dt.date(2025, 10, 21)}
_QUANT_2 = Decimal("0.01")
_QUANT_6 = Decimal("0.000001")

_BASE_PRICES: dict[str, Decimal] = {
    "ACB": Decimal("24000"),
    "BCM": Decimal("62000"),
    "BID": Decimal("46000"),
    "BSR": Decimal("21000"),
    "BVH": Decimal("43000"),
    "CTG": Decimal("33000"),
    "DGC": Decimal("90000"),
    "FPT": Decimal("96000"),
    "GAS": Decimal("76000"),
    "GVR": Decimal("28000"),
    "HDB": Decimal("23000"),
    "HPG": Decimal("27000"),
    "LPB": Decimal("16000"),
    "MBB": Decimal("24500"),
    "MCH": Decimal("120000"),
    "MSN": Decimal("71000"),
    "MWG": Decimal("52000"),
    "PLX": Decimal("39000"),
    "POW": Decimal("13500"),
    "SAB": Decimal("58000"),
    "SHB": Decimal("11500"),
    "SSB": Decimal("21000"),
    "SSI": Decimal("32000"),
    "STB": Decimal("30000"),
    "TCB": Decimal("22500"),
    "TCX": Decimal("47000"),
    "TPB": Decimal("18000"),
    "VCB": Decimal("88000"),
    "VHM": Decimal("42000"),
    "VIB": Decimal("20500"),
    "VIC": Decimal("43500"),
    "VJC": Decimal("102000"),
    "VNM": Decimal("67000"),
    "VPB": Decimal("19500"),
    "VPL": Decimal("85000"),
    "VRE": Decimal("23500"),
}

_VN30_INDUSTRY_MAP: dict[str, tuple[str, str]] = {
    "ACB": ("551010", "Financials"),
    "BCM": ("601010", "Real Estate"),
    "BID": ("551010", "Financials"),
    "BSR": ("501020", "Energy"),
    "BVH": ("551010", "Financials"),
    "CTG": ("551010", "Financials"),
    "DGC": ("511010", "Basic Materials"),
    "FPT": ("572010", "Technology"),
    "GAS": ("591010", "Utilities"),
    "GVR": ("512010", "Basic Materials"),
    "HDB": ("551010", "Financials"),
    "HPG": ("512010", "Basic Materials"),
    "LPB": ("551010", "Financials"),
    "MBB": ("551010", "Financials"),
    "MCH": ("543010", "Consumer Staples"),
    "MSN": ("541020", "Consumer Staples"),
    "MWG": ("534030", "Consumer Discretionary"),
    "PLX": ("501020", "Energy"),
    "POW": ("591010", "Utilities"),
    "SAB": ("541020", "Consumer Staples"),
    "SHB": ("551010", "Financials"),
    "SSB": ("551010", "Financials"),
    "SSI": ("551010", "Financials"),
    "STB": ("551010", "Financials"),
    "TCB": ("551010", "Financials"),
    "TCX": ("551020", "Financials"),
    "TPB": ("551010", "Financials"),
    "VCB": ("551010", "Financials"),
    "VHM": ("601010", "Real Estate"),
    "VIB": ("551010", "Financials"),
    "VIC": ("601010", "Real Estate"),
    "VJC": ("524050", "Industrials"),
    "VNM": ("541020", "Consumer Staples"),
    "VPB": ("551010", "Financials"),
    "VPL": ("533010", "Consumer Discretionary"),
    "VRE": ("601010", "Real Estate"),
}


def _trading_days(start: dt.date, end: dt.date, holidays: set[dt.date]) -> list[dt.date]:
    days: list[dt.date] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5 and cur not in holidays:
            days.append(cur)
        cur += dt.timedelta(days=1)
    return days


def _vjc_halt_dates(holidays: set[dt.date]) -> set[dt.date]:
    """Deterministic 15 trading sessions in Jan-Feb 2024 for F12 / IT-03 halt testing."""
    halted: set[dt.date] = set()
    cur = _HALT_START
    while len(halted) < 15:
        if cur.weekday() < 5 and cur not in holidays:
            halted.add(cur)
        cur += dt.timedelta(days=1)
    return halted


def _day_wave(symbol: str, d: dt.date) -> Decimal:
    """Deterministic gentle price curve based on epoch day and ticker hash."""
    seed = sum(ord(ch) for ch in symbol)
    day_num = (d - dt.date(2022, 1, 1)).days
    bps = ((day_num * 17 + seed * 13) % 601) - 300  # -3.00% .. +3.00%
    trend = Decimal(day_num) * Decimal("0.00015")
    return Decimal("1") + trend + Decimal(bps) / Decimal("10000")


class FixtureProvider:
    """Deterministic offline provider implementing all 4 extractor protocols."""

    def __init__(
        self,
        *,
        symbols: Sequence[str],
        holidays: set[dt.date] | None = None,
        as_of: dt.datetime | None = None,
        scenario: Literal["baseline", "synthetic_price_revision_3pct"] = "baseline",
        fx_min_date: dt.date | None = None,
    ) -> None:
        self._symbols = tuple(s.strip().upper() for s in symbols)
        self._holidays = holidays or set()
        self._as_of = as_of
        self._scenario = scenario
        self._fx_min_date = fx_min_date
        self._halt_dates = _vjc_halt_dates(self._holidays)

    def _extracted_at(self, end_date: dt.date) -> dt.datetime:
        if self._as_of is not None:
            return self._as_of
        return dt.datetime.combine(end_date, dt.time(18, 0), tzinfo=TZ_ICT)

    def fetch_equity_bars(
        self,
        symbols: Sequence[str],
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[EquityBar]:
        sessions = _trading_days(start_date, end_date, self._holidays)
        extracted_at = self._extracted_at(end_date)
        rev_cutoff = sessions[-20] if len(sessions) >= 20 else end_date + dt.timedelta(days=1)
        bars: list[EquityBar] = []

        for raw_sym in symbols:
            sym = raw_sym.strip().upper()
            base = _BASE_PRICES.get(sym, Decimal("30000"))
            for td in sessions:
                if td < _LISTING_DATES.get(sym, td):
                    continue
                if sym == "VJC" and td in self._halt_dates:
                    continue
                close_px = (base * _day_wave(sym, td)).quantize(_QUANT_2, rounding=ROUND_HALF_UP)
                if (
                    self._scenario == "synthetic_price_revision_3pct"
                    and sym == "FPT"
                    and td < rev_cutoff
                ):
                    close_px = (close_px * Decimal("0.97")).quantize(
                        _QUANT_2, rounding=ROUND_HALF_UP
                    )
                if td == _FLAT_CANDLE_DATE and sym == "VCB":
                    open_px = high_px = low_px = close_px
                else:
                    open_px = (close_px * Decimal("0.995")).quantize(
                        _QUANT_2, rounding=ROUND_HALF_UP
                    )
                    high_px = (max(open_px, close_px) * Decimal("1.012")).quantize(
                        _QUANT_2, rounding=ROUND_HALF_UP
                    )
                    low_px = (min(open_px, close_px) * Decimal("0.988")).quantize(
                        _QUANT_2, rounding=ROUND_HALF_UP
                    )
                bars.append(
                    EquityBar(
                        symbol=sym,
                        trading_date=td,
                        open_vnd=open_px,
                        high_vnd=high_px,
                        low_vnd=low_px,
                        close_vnd=close_px,
                        volume=1_500_000 + ((td - dt.date(2022, 1, 1)).days % 50) * 25_000,
                        source="fixture",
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
        sessions = _trading_days(start_date, end_date, self._holidays)
        extracted_at = self._extracted_at(end_date)
        bars: list[IndexBar] = []
        for raw_code in codes:
            code = raw_code.strip().upper()
            for td in sessions:
                if td == _INDEX_GAP_DATE:
                    continue
                close_pts = (Decimal("1200") * _day_wave(code, td)).quantize(
                    _QUANT_2, rounding=ROUND_HALF_UP
                )
                open_pts = (close_pts * Decimal("0.997")).quantize(_QUANT_2, rounding=ROUND_HALF_UP)
                high_pts = (max(open_pts, close_pts) * Decimal("1.008")).quantize(
                    _QUANT_2, rounding=ROUND_HALF_UP
                )
                low_pts = (min(open_pts, close_pts) * Decimal("0.992")).quantize(
                    _QUANT_2, rounding=ROUND_HALF_UP
                )
                bars.append(
                    IndexBar(
                        index_code=code,
                        trading_date=td,
                        open_points=open_pts,
                        high_points=high_pts,
                        low_points=low_pts,
                        close_points=close_pts,
                        volume=650_000_000,
                        source="fixture",
                        extracted_at=extracted_at,
                    )
                )
        return bars

    def fetch_fx_rates(
        self,
        pairs: Sequence[str],
        start_date: dt.date,
        end_date: dt.date,
    ) -> list[FxRate]:
        effective_start = max(start_date, self._fx_min_date) if self._fx_min_date else start_date
        extracted_at = self._extracted_at(end_date)
        pair_meta: dict[str, tuple[str, str, Decimal]] = {
            "USDVND=X": ("USD", "VND", Decimal("25200")),
            "EURVND=X": ("EUR", "VND", Decimal("27400")),
            "JPY=X": ("USD", "JPY", Decimal("152")),
        }
        rates: list[FxRate] = []
        cur = effective_start
        while cur <= end_date:
            if cur.weekday() < 5:
                for pair in pairs:
                    if pair not in pair_meta:
                        raise ValueError(f"Unsupported FX pair {pair!r}")
                    base_ccy, quote_ccy, anchor = pair_meta[pair]
                    wave = _day_wave(pair, cur)
                    val = (anchor * wave).quantize(_QUANT_6, rounding=ROUND_HALF_UP)
                    rates.append(
                        FxRate(
                            base_currency=base_ccy,
                            quote_currency=quote_ccy,
                            rate_date=cur,
                            rate=val,
                            source="fixture",
                            extracted_at=extracted_at,
                        )
                    )
            cur += dt.timedelta(days=1)
        return rates

    def fetch_company_profiles(self, symbols: Sequence[str]) -> list[CompanyProfile]:
        extracted_at = self._as_of or dt.datetime(2026, 12, 1, 18, 0, tzinfo=TZ_ICT)
        profiles: list[CompanyProfile] = []
        for raw_sym in symbols:
            sym = raw_sym.strip().upper()
            icb_code, icb_name = _VN30_INDUSTRY_MAP.get(sym, ("551010", "Financials"))
            profiles.append(
                CompanyProfile(
                    symbol=sym,
                    name_vi=f"Cong ty Co phan {sym}",
                    name_en=f"{sym} Joint Stock Company",
                    exchange_code="HOSE",
                    icb_industry_code=icb_code,
                    icb_industry_name=icb_name,
                    source="fixture",
                    extracted_at=extracted_at,
                )
            )
        return profiles
