"""Exact Decimal conversion and quantization helpers for prices and FX rates."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

_THOUSAND = Decimal("1000")


def to_decimal(value: float | int | str | Decimal, *, places: int = 2) -> Decimal:
    """Convert a numeric input to a quantized Decimal without float drift."""
    quantum = Decimal(10) ** -places
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return dec.quantize(quantum, rounding=ROUND_HALF_UP)


def dnse_price_to_vnd(value: float | int | str | Decimal) -> Decimal:
    """Scale DNSE equity prices (quoted in thousands of VND) to exact full VND."""
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return (dec * _THOUSAND).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
