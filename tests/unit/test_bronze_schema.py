"""Unit tests for Bronze dlt column contracts and record serialization."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.loaders.bronze import (
    BRONZE_SCHEMAS,
    serialize_bronze_row,
)


def test_bronze_schemas_cover_all_five_tables_with_explicit_decimals() -> None:
    expected_tables = {
        "raw_equity_ohlcv",
        "raw_index_ohlcv",
        "raw_fx_rates",
        "raw_company_profiles",
        "price_revision_log",
    }
    assert set(BRONZE_SCHEMAS.keys()) == expected_tables

    eq_cols = BRONZE_SCHEMAS["raw_equity_ohlcv"].columns
    assert eq_cols["close_vnd"]["data_type"] == "decimal"
    assert eq_cols["close_vnd"]["precision"] == 18
    assert eq_cols["close_vnd"]["scale"] == 2
    assert BRONZE_SCHEMAS["raw_equity_ohlcv"].primary_key == ("symbol", "trading_date")

    idx_cols = BRONZE_SCHEMAS["raw_index_ohlcv"].columns
    assert idx_cols["close_points"]["precision"] == 12
    assert idx_cols["close_points"]["scale"] == 2

    fx_cols = BRONZE_SCHEMAS["raw_fx_rates"].columns
    assert fx_cols["rate"]["precision"] == 18
    assert fx_cols["rate"]["scale"] == 6

    prof_spec = BRONZE_SCHEMAS["raw_company_profiles"]
    assert prof_spec.primary_key == ("symbol", "extracted_date")

    rev_cols = BRONZE_SCHEMAS["price_revision_log"].columns
    assert rev_cols["rel_diff"]["precision"] == 10
    assert rev_cols["rel_diff"]["scale"] == 6
    assert BRONZE_SCHEMAS["price_revision_log"].primary_key == (
        "symbol",
        "trading_date",
        "run_id",
    )


def test_serialize_bronze_row_maps_system_columns_and_ict_extracted_date() -> None:
    # 2026-12-03 18:00 UTC = 2026-12-04 01:00 ICT -> extracted_date must be 2026-12-04
    ts_utc = dt.datetime(2026, 12, 3, 18, 0, tzinfo=dt.UTC)
    prof_row = serialize_bronze_row(
        "profile",
        {
            "symbol": "FPT",
            "name_vi": "CTCP FPT",
            "name_en": "FPT Corporation",
            "exchange_code": "HOSE",
            "icb_industry_code": "572010",
            "icb_industry_name": "IT",
            "source": "simplize",
            "extracted_at": ts_utc,
            "_part": 0,
            "_row_index": 0,
        },
        run_id="run_1",
        run_type="daily",
    )
    assert prof_row["extracted_date"] == dt.date(2026, 12, 4)
    assert prof_row["_source"] == "simplize"
    assert prof_row["_extracted_at"] == ts_utc
    assert prof_row["_run_id"] == "run_1"
    assert prof_row["_run_type"] == "daily"
    assert "_part" not in prof_row

    # Also handle ICT input datetime normalized to UTC
    ts_ict = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    eq_row = serialize_bronze_row(
        "equity",
        {
            "symbol": "FPT",
            "trading_date": dt.date(2026, 12, 4),
            "open_vnd": Decimal("45000.00"),
            "high_vnd": Decimal("45500.00"),
            "low_vnd": Decimal("44800.00"),
            "close_vnd": Decimal("45100.00"),
            "volume": 1000,
            "source": "dnse",
            "extracted_at": ts_ict,
        },
        run_id="run_2",
        run_type="daily",
    )
    assert eq_row["_extracted_at"] == dt.datetime(2026, 12, 4, 11, 0, tzinfo=dt.UTC)
