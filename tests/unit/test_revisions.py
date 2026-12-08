"""Unit tests for historical price revision detection (F3)."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

from vn_stock_etl.domain.models import EquityBar
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.loaders.revisions import PriceRevisionDetector


def _bar(sym: str, d: dt.date, close_vnd: str) -> EquityBar:
    c = Decimal(close_vnd)
    return EquityBar(
        symbol=sym,
        trading_date=d,
        open_vnd=c,
        high_vnd=c + Decimal("500.00"),
        low_vnd=c - Decimal("500.00"),
        close_vnd=c,
        volume=100_000,
        source="dnse",
        extracted_at=dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT),
    )


def test_price_revision_detector_f3_thresholds() -> None:
    detector = PriceRevisionDetector(
        rel_tol=Decimal("0.002"),
        abs_tol=Decimal("20"),
    )
    d1 = dt.date(2026, 11, 20)
    d2 = dt.date(2026, 11, 21)
    d3 = dt.date(2026, 11, 22)
    d4 = dt.date(2026, 11, 23)

    stored = {
        ("POW", d1): Decimal("4000.00"),  # 10 VND diff = 0.25% rel, <= 20 VND abs -> ignore
        ("FPT", d2): Decimal("50000.00"),  # 200 VND diff = 0.40% rel, > 20 VND abs -> flag
        ("VCB", d3): Decimal("80000.00"),  # 50% split -> flag
    }
    incoming = [
        _bar("POW", d1, "4010.00"),
        _bar("FPT", d2, "50200.00"),
        _bar("VCB", d3, "40000.00"),
        _bar("HPG", d4, "20000.00"),  # not in stored -> ignore
    ]

    revs = detector.detect(incoming, stored)
    assert [(r.symbol, r.trading_date) for r in revs] == [("FPT", d2), ("VCB", d3)]
    assert revs[0].old_close_vnd == Decimal("50000.00")
    assert revs[0].new_close_vnd == Decimal("50200.00")
    assert revs[0].rel_diff == Decimal("0.004000")
    assert revs[1].rel_diff == Decimal("0.500000")
