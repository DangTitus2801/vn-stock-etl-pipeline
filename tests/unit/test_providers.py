"""Unit tests for market data providers, retry/pacing behavior, and fixture scenarios."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.extractors.dnse import DnseProvider
from vn_stock_etl.extractors.fixture import FixtureProvider
from vn_stock_etl.extractors.gateway import MarketDataGateway
from vn_stock_etl.extractors.simplize import SimplizeProvider
from vn_stock_etl.extractors.yahoo_fx import YahooFxProvider

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "http"


def _load_fixture(name: str) -> dict[str, object]:
    return dict(json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8")))


@respx.mock
def test_dnse_provider_parses_equity_and_index_and_paginates() -> None:
    fpt_sample = _load_fixture("dnse_stock_fpt_sample.json")
    vnindex_sample = _load_fixture("dnse_index_vnindex_sample.json")

    # Test nextTime pagination on stock endpoint
    page1 = {
        "t": [1662516000],
        "o": [46.6],
        "h": [46.81],
        "l": [45.79],
        "c": [45.79],
        "v": [2236400],
        "nextTime": 1796176800,
    }
    page2 = {
        "t": [1796176800],
        "o": [45.6],
        "h": [46.3],
        "l": [45.1],
        "c": [45.1],
        "v": [10776500],
        "nextTime": 0,
    }
    stock_route = respx.get("https://services.entrade.com.vn/chart-api/v2/ohlcs/stock").mock(
        side_effect=[
            httpx.Response(200, json=page1),
            httpx.Response(200, json=page2),
        ]
    )
    respx.get("https://services.entrade.com.vn/chart-api/v2/ohlcs/index").mock(
        return_value=httpx.Response(200, json=vnindex_sample)
    )

    provider = DnseProvider(pacing_seconds=0.0, max_attempts=2, retry_wait_seconds=0.0)
    bars = provider.fetch_equity_bars(["FPT"], dt.date(2022, 9, 7), dt.date(2026, 12, 2))
    assert stock_route.call_count == 2
    assert len(bars) == 2
    assert bars[0].trading_date == dt.date(2022, 9, 7)
    assert bars[0].close_vnd == Decimal("45790.00")
    assert bars[1].close_vnd == Decimal("45100.00")
    assert bars[0].source == "dnse"

    idx_bars = provider.fetch_index_bars(["VNINDEX"], dt.date(2022, 9, 7), dt.date(2026, 12, 2))
    assert len(idx_bars) == len(cast(list[Any], vnindex_sample["t"]))
    assert idx_bars[0].index_code == "VNINDEX"
    assert idx_bars[0].close_points < Decimal("5000")
    assert len(cast(list[Any], fpt_sample["t"])) == 8


@respx.mock
def test_dnse_provider_raises_on_500_respects_429_and_handles_empty() -> None:
    respx.get("https://services.entrade.com.vn/chart-api/v2/ohlcs/stock").mock(
        return_value=httpx.Response(500, json={"error": "upstream down"})
    )
    provider = DnseProvider(pacing_seconds=0.0, max_attempts=2, retry_wait_seconds=0.0)
    with pytest.raises(httpx.HTTPStatusError):
        provider.fetch_equity_bars(["FPT"], dt.date(2026, 12, 1), dt.date(2026, 12, 2))

    # 429 with Retry-After succeeds on retry; 200 empty returns []
    respx.get("https://services.entrade.com.vn/chart-api/v2/ohlcs/stock").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json={"t": [], "o": [], "h": [], "l": [], "c": [], "v": []}),
        ]
    )
    empty = provider.fetch_equity_bars(["FPT"], dt.date(2026, 12, 1), dt.date(2026, 12, 2))
    assert empty == []


@respx.mock
def test_yahoo_fx_provider_parses_bst_gmt_and_skips_nulls() -> None:
    usdvnd_sample = _load_fixture("yahoo_fx_usdvnd_sample.json")
    # Inject one null close bar to verify null filtering
    chart = cast(dict[str, Any], usdvnd_sample["chart"])
    res_block = cast(dict[str, Any], chart["result"][0])
    res_block["timestamp"].append(1704240000)
    res_block["indicators"]["quote"][0]["close"].append(None)

    respx.get("https://query1.finance.yahoo.com/v8/finance/chart/USDVND%3DX").mock(
        return_value=httpx.Response(200, json=usdvnd_sample)
    )
    provider = YahooFxProvider(pacing_seconds=0.0, max_attempts=2, retry_wait_seconds=0.0)
    rates = provider.fetch_fx_rates(["USDVND=X"], dt.date(2024, 1, 1), dt.date(2026, 12, 3))

    dates = {r.rate_date for r in rates}
    assert dt.date(2024, 1, 1) in dates
    assert dt.date(2024, 7, 1) in dates  # BST 23:00 UTC on 2024-06-30 -> 2024-07-01 London
    assert dt.date(2024, 1, 3) not in dates  # null close filtered out
    assert all(r.base_currency == "USD" and r.quote_currency == "VND" for r in rates)


@respx.mock
def test_simplize_provider_projects_contract_fields_and_skips_404() -> None:
    fpt_sample = _load_fixture("simplize_company_fpt_sample.json")
    respx.get("https://api2.simplize.vn/api/company/summary/FPT").mock(
        return_value=httpx.Response(200, json=fpt_sample)
    )
    respx.get("https://api2.simplize.vn/api/company/summary/MISSING").mock(
        return_value=httpx.Response(404, json={"message": "Not found"})
    )

    provider = SimplizeProvider(pacing_seconds=0.0, max_attempts=2, retry_wait_seconds=0.0)
    profiles = provider.fetch_company_profiles(["FPT", "MISSING"])
    assert len(profiles) == 1
    assert profiles[0].symbol == "FPT"
    assert profiles[0].exchange_code == "HOSE"
    assert profiles[0].icb_industry_code == "572010"
    assert profiles[0].icb_industry_name == "Phần mềm và dịch vụ CNTT"


def test_fixture_provider_deterministic_clock_halt_flat_and_revision_scenario() -> None:
    symbols = ("FPT", "VCB", "VJC")
    holidays = {dt.date(2024, 1, 1)}
    as_of = dt.datetime(2024, 3, 15, 18, 0, tzinfo=TZ_ICT)

    base = FixtureProvider(
        symbols=symbols,
        holidays=holidays,
        as_of=as_of,
        scenario="baseline",
    )
    eq_base = base.fetch_equity_bars(symbols, dt.date(2023, 12, 1), dt.date(2024, 3, 15))
    idx_base = base.fetch_index_bars(["VNINDEX"], dt.date(2023, 12, 1), dt.date(2024, 3, 15))
    fx_base = base.fetch_fx_rates(
        ("USDVND=X", "EURVND=X", "JPY=X"), dt.date(2023, 12, 1), dt.date(2024, 3, 15)
    )

    assert all(b.extracted_at == as_of for b in eq_base)
    assert all(b.source == "fixture" for b in eq_base)
    assert all(b.trading_date != dt.date(2024, 1, 1) for b in idx_base)
    assert any(b.open_vnd == b.high_vnd == b.low_vnd == b.close_vnd for b in eq_base)

    # Check VJC 15-session halt, and that VNINDEX misses one session the tickers traded on
    sessions = [b.trading_date for b in eq_base if b.symbol == "VCB"]
    vjc_dates = {b.trading_date for b in eq_base if b.symbol == "VJC"}
    assert len(sessions) - len(vjc_dates) == 15
    assert set(sessions) - {b.trading_date for b in idx_base} == {dt.date(2023, 12, 20)}
    assert base.fetch_equity_bars(["VPL"], dt.date(2025, 5, 1), dt.date(2025, 5, 13))[
        0
    ].trading_date == dt.date(2025, 5, 13)

    # Check synthetic_price_revision_3pct scales FPT before last 20 sessions by 0.97 only
    rev = FixtureProvider(
        symbols=symbols,
        holidays=holidays,
        as_of=as_of,
        scenario="synthetic_price_revision_3pct",
    )
    eq_rev = rev.fetch_equity_bars(symbols, dt.date(2023, 12, 1), dt.date(2024, 3, 15))
    base_map = {(b.symbol, b.trading_date): b.close_vnd for b in eq_base}
    rev_map = {(b.symbol, b.trading_date): b.close_vnd for b in eq_rev}

    cutoff = sessions[-20]
    for td in sessions:
        if td < cutoff:
            expected = (base_map[("FPT", td)] * Decimal("0.97")).quantize(Decimal("0.01"))
            assert rev_map[("FPT", td)] == expected
        else:
            assert rev_map[("FPT", td)] == base_map[("FPT", td)]
        assert rev_map[("VCB", td)] == base_map[("VCB", td)]

    # FX has rates for all 3 source pairs and includes as_of London date
    assert {f.base_currency for f in fx_base} == {"USD", "EUR"}
    assert any(f.rate_date == dt.date(2024, 3, 15) for f in fx_base)


def test_gateway_from_settings_fixture_and_live(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_ACCESS_KEY", "a")
    monkeypatch.setenv("S3_SECRET_KEY", "b")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    s_fix = PipelineSettings(_env_file=None)
    gw = MarketDataGateway.from_settings(s_fix)
    assert len(gw.profiles(["FPT", "VCB"])) == 2
    assert len(gw.index(["VNINDEX"], dt.date(2024, 3, 1), dt.date(2024, 3, 1))) == 1

    monkeypatch.setenv("DATA_SOURCE_MODE", "live")
    s_live = PipelineSettings(_env_file=None)
    gw_live = MarketDataGateway.from_settings(s_live)
    assert gw_live is not None
