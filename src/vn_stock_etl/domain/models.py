"""Immutable Pydantic v2 domain records with strict financial invariants."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _require_tz_aware(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("extracted_at must be timezone-aware")
    return value


def _normalize_code(value: str) -> str:
    cleaned = value.strip().upper()
    if not cleaned:
        raise ValueError("identifier code must not be empty")
    return cleaned


def _trim_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned else None


def _validate_ohlc(
    open_p: Decimal,
    high_p: Decimal,
    low_p: Decimal,
    close_p: Decimal,
) -> None:
    if low_p <= 0:
        raise ValueError(f"low must be strictly positive, got {low_p}")
    if high_p < max(open_p, close_p):
        raise ValueError(f"high ({high_p}) must be >= max(open={open_p}, close={close_p})")
    if low_p > min(open_p, close_p):
        raise ValueError(f"low ({low_p}) must be <= min(open={open_p}, close={close_p})")


class EquityBar(BaseModel):
    """Daily split/dividend-adjusted OHLCV equity bar in full VND."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    trading_date: dt.date
    open_vnd: Decimal
    high_vnd: Decimal
    low_vnd: Decimal
    close_vnd: Decimal
    volume: int = Field(ge=0)
    source: str = Field(min_length=1)
    extracted_at: dt.datetime

    @field_validator("symbol")
    @classmethod
    def _clean_symbol(cls, v: str) -> str:
        return _normalize_code(v)

    @field_validator("extracted_at")
    @classmethod
    def _check_tz(cls, v: dt.datetime) -> dt.datetime:
        return _require_tz_aware(v)

    @model_validator(mode="after")
    def _check_ohlc(self) -> EquityBar:
        _validate_ohlc(self.open_vnd, self.high_vnd, self.low_vnd, self.close_vnd)
        return self


class IndexBar(BaseModel):
    """Daily market benchmark index bar in index points."""

    model_config = ConfigDict(frozen=True)

    index_code: str
    trading_date: dt.date
    open_points: Decimal
    high_points: Decimal
    low_points: Decimal
    close_points: Decimal
    volume: int = Field(ge=0)
    source: str = Field(min_length=1)
    extracted_at: dt.datetime

    @field_validator("index_code")
    @classmethod
    def _clean_code(cls, v: str) -> str:
        return _normalize_code(v)

    @field_validator("extracted_at")
    @classmethod
    def _check_tz(cls, v: dt.datetime) -> dt.datetime:
        return _require_tz_aware(v)

    @model_validator(mode="after")
    def _check_ohlc(self) -> IndexBar:
        _validate_ohlc(self.open_points, self.high_points, self.low_points, self.close_points)
        return self


class FxRate(BaseModel):
    """Daily foreign exchange rate anchored to exchange-local rate_date."""

    model_config = ConfigDict(frozen=True)

    base_currency: str
    quote_currency: str
    rate_date: dt.date
    rate: Decimal = Field(gt=Decimal("0"))
    source: str = Field(min_length=1)
    extracted_at: dt.datetime

    @field_validator("base_currency", "quote_currency")
    @classmethod
    def _clean_ccy(cls, v: str) -> str:
        code = _normalize_code(v)
        if len(code) != 3:
            raise ValueError(f"currency code must be 3 chars, got {code!r}")
        return code

    @field_validator("extracted_at")
    @classmethod
    def _check_tz(cls, v: dt.datetime) -> dt.datetime:
        return _require_tz_aware(v)


class CompanyProfile(BaseModel):
    """Current snapshot of corporate reference metadata for a VN30 ticker."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    name_vi: str | None = None
    name_en: str | None = None
    exchange_code: str | None = None
    icb_industry_code: str | None = None
    icb_industry_name: str | None = None
    source: str = Field(min_length=1)
    extracted_at: dt.datetime

    @field_validator("symbol")
    @classmethod
    def _clean_symbol(cls, v: str) -> str:
        return _normalize_code(v)

    @field_validator(
        "name_vi",
        "name_en",
        "exchange_code",
        "icb_industry_code",
        "icb_industry_name",
    )
    @classmethod
    def _clean_optional_text(cls, v: str | None) -> str | None:
        return _trim_optional(v)

    @field_validator("extracted_at")
    @classmethod
    def _check_tz(cls, v: dt.datetime) -> dt.datetime:
        return _require_tz_aware(v)
