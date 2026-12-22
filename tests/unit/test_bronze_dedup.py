"""Unit tests for deterministic intra-batch deduplication and revision exclusions."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest

from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.loaders.bronze import BronzeLoader, dedup_by_pk


def test_dedup_by_pk_keeps_latest_extracted_at_part_row_index() -> None:
    t1 = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    t2 = dt.datetime(2026, 12, 4, 18, 5, tzinfo=TZ_ICT)
    rows = [
        {
            "symbol": "FPT",
            "trading_date": dt.date(2026, 12, 3),
            "close_vnd": Decimal("45000.00"),
            "extracted_at": t1,
            "_part": 1,
            "_row_index": 5,
        },
        {
            "symbol": "FPT",
            "trading_date": dt.date(2026, 12, 3),
            "close_vnd": Decimal("45100.00"),
            "extracted_at": t2,
            "_part": 0,
            "_row_index": 0,
        },
        {
            "symbol": "VCB",
            "trading_date": dt.date(2026, 12, 3),
            "close_vnd": Decimal("50000.00"),
            "extracted_at": t1,
            "_part": 0,
            "_row_index": 0,
        },
        {
            "symbol": "VCB",
            "trading_date": dt.date(2026, 12, 3),
            "close_vnd": Decimal("50200.00"),
            "extracted_at": t1,
            "_part": 0,
            "_row_index": 3,
        },
    ]

    deduped = dedup_by_pk(rows, ("symbol", "trading_date"))
    by_sym = {r["symbol"]: r for r in deduped}
    assert len(deduped) == 2
    assert by_sym["FPT"]["close_vnd"] == Decimal("45100.00")
    assert by_sym["VCB"]["close_vnd"] == Decimal("50200.00")


def test_load_current_excludes_revised_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    loader = BronzeLoader(pg_dsn="postgresql://u:p@127.0.0.1:5432/db")
    captured: list[dict[str, object]] = []

    fake_pipeline = MagicMock()

    def _capture_run(res: Any, **_kwargs: Any) -> None:
        captured.extend(list(res))

    fake_pipeline.has_pending_data = False
    fake_pipeline.run.side_effect = _capture_run
    monkeypatch.setattr(loader, "_build_pipeline", lambda _name: fake_pipeline)

    t1 = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    rows = [
        {
            "symbol": "FPT",
            "trading_date": dt.date(2026, 12, 3),
            "open_vnd": Decimal("45000.00"),
            "high_vnd": Decimal("45500.00"),
            "low_vnd": Decimal("44800.00"),
            "close_vnd": Decimal("45100.00"),
            "volume": 1000,
            "source": "dnse",
            "extracted_at": t1,
            "_part": 0,
            "_row_index": 0,
        },
        {
            "symbol": "VCB",
            "trading_date": dt.date(2026, 12, 3),
            "open_vnd": Decimal("50000.00"),
            "high_vnd": Decimal("50500.00"),
            "low_vnd": Decimal("49800.00"),
            "close_vnd": Decimal("50100.00"),
            "volume": 2000,
            "source": "dnse",
            "extracted_at": t1,
            "_part": 0,
            "_row_index": 1,
        },
    ]

    count = loader.load_current(
        "equity",
        rows,
        run_id="r1",
        run_type="daily",
        exclude_symbols=["FPT"],
    )
    assert count == 1
    assert [r["symbol"] for r in captured] == ["VCB"]
    assert "_part" not in captured[0]
    assert "_row_index" not in captured[0]
