"""Integration tests verifying least-privilege grants for bi_reader."""

from __future__ import annotations

import uuid

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from vn_stock_etl import cli
from vn_stock_etl.bi import MetabaseBootstrapConfig

pytestmark = pytest.mark.integration


def test_bi_reader_has_readonly_gold_marts_access_only(
    warehouse: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader_password = MetabaseBootstrapConfig().bi_reader_password.get_secret_value()
    reader_dsn = make_conninfo(warehouse, user="bi_reader", password=reader_password)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

    assert (
        cli.main(
            [
                "run-window",
                "--run-id",
                f"bi-{uuid.uuid4().hex[:8]}",
                "--mode",
                "backfill",
                "--start",
                "2024-01-02",
                "--end",
                "2024-01-19",
                "--ingestion-date",
                "2024-01-19",
                "--as-of",
                "2024-01-19T18:00:00+07:00",
            ]
        )
        == 0
    )

    with psycopg.connect(reader_dsn) as conn:
        cnt = conn.execute("SELECT count(*) FROM gold_marts.fct_daily_stock_metrics").fetchone()
        assert cnt is not None and cnt[0] > 0

        for forbidden in (
            "SELECT count(*) FROM bronze_raw.raw_equity_ohlcv",
            "SELECT count(*) FROM silver_stg.stg_equity_ohlcv",
            "SELECT count(*) FROM silver_int.int_trading_calendar",
            "SELECT count(*) FROM gold_staging.fct_daily_stock_metrics",
            "DELETE FROM gold_marts.fct_daily_stock_metrics WHERE false",
        ):
            with (
                pytest.raises(psycopg.errors.InsufficientPrivilege),
                conn.transaction(),
            ):
                conn.execute(forbidden)
