"""Historical price-revision detector for retroactively adjusted equity feeds (F3)."""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from vn_stock_etl.domain.models import EquityBar

_REL_QUANT = Decimal("0.000001")


@dataclass(frozen=True)
class PriceRevision:
    """Detected close-price divergence exceeding tolerance between lake and Bronze."""

    symbol: str
    trading_date: dt.date
    old_close_vnd: Decimal
    new_close_vnd: Decimal
    rel_diff: Decimal


class PriceRevisionDetector:
    """Detects retroactive equity adjustments exceeding both relative and VND tolerances."""

    def __init__(self, rel_tol: Decimal, abs_tol: Decimal) -> None:
        self._rel_tol = rel_tol
        self._abs_tol = abs_tol

    def detect(
        self,
        incoming: Sequence[EquityBar],
        stored_closes: Mapping[tuple[str, dt.date], Decimal],
    ) -> list[PriceRevision]:
        revisions: list[PriceRevision] = []
        for bar in incoming:
            old_close = stored_closes.get((bar.symbol, bar.trading_date))
            if old_close is None or old_close <= 0:
                continue
            abs_diff = abs(bar.close_vnd - old_close)
            if abs_diff <= self._abs_tol:
                continue
            rel_diff = (abs_diff / old_close).quantize(_REL_QUANT, rounding=ROUND_HALF_UP)
            if rel_diff <= self._rel_tol:
                continue
            revisions.append(
                PriceRevision(
                    symbol=bar.symbol,
                    trading_date=bar.trading_date,
                    old_close_vnd=old_close,
                    new_close_vnd=bar.close_vnd,
                    rel_diff=rel_diff,
                )
            )
        return revisions
