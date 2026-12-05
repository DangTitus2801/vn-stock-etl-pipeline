"""Unit tests for source-timezone date mapping, VND unit scaling, and market domain models."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from pydantic import ValidationError

from vn_stock_etl.domain.models import CompanyProfile, EquityBar, FxRate, IndexBar
from vn_stock_etl.domain.time import epoch_to_local_date
from vn_stock_etl.domain.units import dnse_price_to_vnd, to_decimal


def test_epoch_to_local_date_f1_boundaries() -> None:
    # 1699981200 = 2023-11-14 17:00:00 UTC = 2023-11-15 00:00:00 Asia/Ho_Chi_Minh
    assert epoch_to_local_date(1699981200, "Asia/Ho_Chi_Minh") == dt.date(2023, 11, 15)
    # 1720998000 = 2024-07-14 23:00:00 UTC = 2024-07-15 00:00:00 Europe/London (BST)
    assert epoch_to_local_date(1720998000, "Europe/London") == dt.date(2024, 7, 15)
    # 1704412800 = 2024-01-05 00:00:00 UTC = 2024-01-05 00:00:00 Europe/London (GMT)
    assert epoch_to_local_date(1704412800, "Europe/London") == dt.date(2024, 1, 5)


def test_dnse_price_to_vnd_f2_exact_decimal() -> None:
    assert dnse_price_to_vnd(45.1) == Decimal("45100.00")
    assert dnse_price_to_vnd("60.06") == Decimal("60060.00")
    assert dnse_price_to_vnd(Decimal("8.195")) == Decimal("8195.00")
    assert to_decimal("1234.567", places=2) == Decimal("1234.57")
    assert to_decimal(160.883, places=6) == Decimal("160.883000")


def test_equity_bar_frozen_and_ohlc_invariants() -> None:
    ts = dt.datetime(2026, 12, 2, 11, 0, tzinfo=dt.UTC)
    bar = EquityBar(
        symbol=" fpt ",
        trading_date=dt.date(2026, 12, 2),
        open_vnd=Decimal("45600.00"),
        high_vnd=Decimal("46300.00"),
        low_vnd=Decimal("45100.00"),
        close_vnd=Decimal("45100.00"),
        volume=10776500,
        source="dnse",
        extracted_at=ts,
    )
    assert bar.symbol == "FPT"
    with pytest.raises(ValidationError):
        bar.close_vnd = Decimal("1.00")  # type: ignore[misc]  # verify frozen mutation fails

    with pytest.raises(ValidationError):
        EquityBar(
            symbol="FPT",
            trading_date=dt.date(2026, 12, 2),
            open_vnd=Decimal("100.00"),
            high_vnd=Decimal("90.00"),
            low_vnd=Decimal("80.00"),
            close_vnd=Decimal("85.00"),
            volume=100,
            source="dnse",
            extracted_at=ts,
        )

    with pytest.raises(ValidationError):
        EquityBar(
            symbol="FPT",
            trading_date=dt.date(2026, 12, 2),
            open_vnd=Decimal("0.00"),
            high_vnd=Decimal("0.00"),
            low_vnd=Decimal("0.00"),
            close_vnd=Decimal("0.00"),
            volume=0,
            source="dnse",
            extracted_at=ts,
        )


def test_index_fx_and_company_profile_models() -> None:
    ts = dt.datetime(2026, 12, 2, 11, 0, tzinfo=dt.UTC)
    idx = IndexBar(
        index_code="vnindex",
        trading_date=dt.date(2026, 12, 2),
        open_points=Decimal("1250.10"),
        high_points=Decimal("1260.00"),
        low_points=Decimal("1245.00"),
        close_points=Decimal("1255.40"),
        volume=500000000,
        source="dnse",
        extracted_at=ts,
    )
    assert idx.index_code == "VNINDEX"

    fx = FxRate(
        base_currency="usd",
        quote_currency="vnd",
        rate_date=dt.date(2026, 12, 1),
        rate=Decimal("25985.000000"),
        source="yahoo_fx",
        extracted_at=ts,
    )
    assert fx.base_currency == "USD"
    assert fx.quote_currency == "VND"

    prof = CompanyProfile(
        symbol=" vcb ",
        name_vi="  Ngân hàng TMCP Ngoại thương Việt Nam ",
        name_en="",
        exchange_code="HOSE",
        icb_industry_code="551010",
        icb_industry_name="  Tài chính ngân hàng ",
        source="simplize",
        extracted_at=ts,
    )
    assert prof.symbol == "VCB"
    assert prof.name_vi == "Ngân hàng TMCP Ngoại thương Việt Nam"
    assert prof.name_en is None

    with pytest.raises(ValidationError):
        FxRate(
            base_currency="USD",
            quote_currency="VND",
            rate_date=dt.date(2026, 12, 1),
            rate=Decimal("25985"),
            source="yahoo_fx",
            extracted_at=dt.datetime(2026, 12, 2, 11, 0),
        )
