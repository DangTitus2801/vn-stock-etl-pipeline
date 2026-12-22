"""Integration tests for Bronze dlt merge, duplicate PK safety, and transactional reload."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.loaders.bronze import (
    BronzeLoader,
    ReloadCoverageError,
    serialize_bronze_row,
)
from vn_stock_etl.loaders.revisions import PriceRevision

pytestmark = pytest.mark.integration


def _eq_row(
    sym: str,
    d: dt.date,
    close: str,
    extracted_at: dt.datetime,
    part: int = 0,
    row_index: int = 0,
) -> dict[str, object]:
    c = Decimal(close)
    return {
        "symbol": sym,
        "trading_date": d,
        "open_vnd": c,
        "high_vnd": c + Decimal("500.00"),
        "low_vnd": c - Decimal("500.00"),
        "close_vnd": c,
        "volume": 500_000,
        "source": "fixture",
        "extracted_at": extracted_at,
        "_part": part,
        "_row_index": row_index,
    }


def test_bronze_postgres_idempotent_merge_dedup_reload_and_revision_log(
    warehouse: str,
    tmp_path: Path,
) -> None:
    loader = BronzeLoader(pg_dsn=warehouse, pipelines_dir=tmp_path / "dlt")
    assert loader.last_loaded_date("equity") is None
    assert loader.stored_closes(["FPT"], dt.date(2026, 12, 1), dt.date(2026, 12, 3)) == {}

    t1 = dt.datetime(2026, 12, 3, 18, 0, tzinfo=TZ_ICT)
    t2 = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)

    # 1. Load initial batch including intra-batch duplicate PK (FPT 2026-12-01)
    batch1 = [
        _eq_row("FPT", dt.date(2026, 12, 1), "45000.00", t1, part=0, row_index=0),
        _eq_row("FPT", dt.date(2026, 12, 1), "45500.00", t1, part=0, row_index=1),
        _eq_row("FPT", dt.date(2026, 12, 2), "45600.00", t1, part=0, row_index=2),
        _eq_row("VCB", dt.date(2026, 12, 1), "88000.00", t1, part=0, row_index=3),
    ]
    loaded1 = loader.load_current("equity", batch1, run_id="r1", run_type="daily")
    assert loaded1 == 3

    # Re-load identical batch -> row count must stay 3
    loader.load_current("equity", batch1, run_id="r1", run_type="daily")
    with psycopg.connect(warehouse) as conn:
        cnt = conn.execute("SELECT count(*) FROM bronze_raw.raw_equity_ohlcv").fetchone()
        assert cnt == (3,)
        vcb_dlt_id_before = conn.execute(
            "SELECT _dlt_load_id FROM bronze_raw.raw_equity_ohlcv WHERE symbol = 'VCB'"
        ).fetchone()

    assert loader.last_loaded_date("equity") == dt.date(2026, 12, 2)
    closes = loader.stored_closes(["FPT"], dt.date(2026, 12, 1), dt.date(2026, 12, 2))
    assert closes[("FPT", dt.date(2026, 12, 1))] == Decimal("45500.00")

    # 2a. A reload that stops before the last stored session must not touch Bronze
    short_batch = [
        _eq_row("FPT", dt.date(2026, 11, 30), "44000.00", t2),
        _eq_row("FPT", dt.date(2026, 12, 1), "44200.00", t2),
    ]
    with pytest.raises(ReloadCoverageError, match=r"FPT stored 2026-12-01\.\.2026-12-02"):
        loader.reload_symbols(short_batch, ["FPT"], run_id="r2", run_type="revision_reload")
    with pytest.raises(ReloadCoverageError, match=r"VCB .* has no rows"):
        loader.reload_symbols([], ["VCB"], run_id="r2", run_type="revision_reload")
    assert loader.stored_date_ranges(["FPT", "VCB", "HPG"]) == {
        "FPT": (dt.date(2026, 12, 1), dt.date(2026, 12, 2)),
        "VCB": (dt.date(2026, 12, 1), dt.date(2026, 12, 1)),
    }

    # 2b. Leftovers of a failed load must not replace the records of the next one
    pending = loader._build_pipeline("bronze_raw_equity_ohlcv")
    stale = _eq_row("HPG", dt.date(2026, 12, 1), "1.00", t1)
    pending.extract(
        [serialize_bronze_row("equity", stale, run_id="r0", run_type="daily")],
        table_name="raw_equity_ohlcv",
    )
    assert pending.has_pending_data
    loader.load_current("equity", [_eq_row("HPG", dt.date(2026, 12, 1), "27000.00", t1)])
    assert loader.stored_closes(["HPG"], dt.date(2026, 12, 1), dt.date(2026, 12, 1)) == {
        ("HPG", dt.date(2026, 12, 1)): Decimal("27000.00")
    }

    # 2c. Reload FPT (replaces all FPT rows while keeping VCB _dlt_load_id untouched)
    reload_batch = [
        *short_batch,
        _eq_row("FPT", dt.date(2026, 12, 2), "44300.00", t2),
        _eq_row("VCB", dt.date(2026, 12, 1), "99999.00", t2),  # must be filtered out
    ]
    reloaded_cnt = loader.reload_symbols(
        reload_batch, ["FPT"], run_id="r2", run_type="revision_reload"
    )
    assert reloaded_cnt == 3

    with psycopg.connect(warehouse) as conn:
        fpt_rows = conn.execute(
            "SELECT trading_date, close_vnd FROM bronze_raw.raw_equity_ohlcv "
            "WHERE symbol = 'FPT' ORDER BY trading_date"
        ).fetchall()
        assert fpt_rows == [
            (dt.date(2026, 11, 30), Decimal("44000.00")),
            (dt.date(2026, 12, 1), Decimal("44200.00")),
            (dt.date(2026, 12, 2), Decimal("44300.00")),
        ]
        vcb_row_after = conn.execute(
            "SELECT close_vnd, _dlt_load_id FROM bronze_raw.raw_equity_ohlcv WHERE symbol = 'VCB'"
        ).fetchone()
        assert vcb_row_after is not None
        assert vcb_row_after[0] == Decimal("88000.00")
        assert (vcb_row_after[1],) == vcb_dlt_id_before
        temp_exists = conn.execute(
            "SELECT to_regclass('bronze_raw._reload_equity_ohlcv')"
        ).fetchone()
        assert temp_exists == (None,)

    # 2d. A later revision must be able to reload the same symbol again
    assert loader.reload_symbols(reload_batch, ["FPT"], run_id="r3") == 3

    # 3. log_revisions idempotent for same run_id
    revs = [
        PriceRevision(
            symbol="FPT",
            trading_date=dt.date(2026, 12, 1),
            old_close_vnd=Decimal("45500.00"),
            new_close_vnd=Decimal("44200.00"),
            rel_diff=Decimal("0.028571"),
        )
    ]
    assert loader.log_revisions([], run_id="r1") == 0  # creates the empty log table
    with psycopg.connect(warehouse) as conn:
        empty = conn.execute("SELECT count(*) FROM bronze_raw.price_revision_log").fetchone()
        assert empty == (0,)
    loader.log_revisions(revs, run_id="r2")
    loader.log_revisions(revs, run_id="r2")
    assert loader.log_revisions([], run_id="r3") == 0
    with psycopg.connect(warehouse) as conn:
        rev_cnt = conn.execute("SELECT count(*) FROM bronze_raw.price_revision_log").fetchone()
        assert rev_cnt == (1,)

    # 4. S3 pipeline_runs audit log idempotent on (run_id, command)
    loader.record_pipeline_run(
        run_id="r2",
        command="load-bronze",
        run_type="daily",
        target_date=dt.date(2026, 12, 1),
        status="ok",
        summary={"equity": 2},
    )
    loader.record_pipeline_run(
        run_id="r2",
        command="load-bronze",
        run_type="daily",
        target_date=dt.date(2026, 12, 1),
        status="ok",
        summary={"equity": 2, "reloaded": 2},
    )
    with psycopg.connect(warehouse) as conn:
        run_cnt = conn.execute("SELECT count(*) FROM bronze_raw.pipeline_runs").fetchone()
        assert run_cnt == (1,)
