"""End-to-end Gold stability and invariance assertions for CI (F3, F5, F11, F12, IT-01..IT-03)."""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import ClientError

from vn_stock_etl import cli
from vn_stock_etl.config import PipelineSettings


def _reset_dw(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        for schema in (
            "bronze_raw",
            "silver_stg",
            "snapshots",
            "silver_int",
            "gold_staging",
            "gold_marts",
        ):
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.execute(f"CREATE SCHEMA {schema} AUTHORIZATION etl_writer")
        conn.execute("GRANT USAGE ON SCHEMA gold_marts TO bi_reader")
        conn.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA gold_marts "
            "GRANT SELECT ON TABLES TO bi_reader"
        )


def _snapshot_metrics(dsn: str, max_date: dt.date) -> dict[tuple[str, dt.date], tuple[object, ...]]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            """
            SELECT symbol, trading_date, close_adj_vnd, sma_20_vnd, sma_50_vnd,
                   sma_200_vnd, high_52w_vnd, low_52w_vnd, daily_return_pct
            FROM gold_marts.fct_daily_stock_metrics
            WHERE trading_date <= %s
            ORDER BY symbol, trading_date
            """,
            (max_date,),
        ).fetchall()
    return {(r[0], r[1]): tuple(r[2:]) for r in rows}


def _clear_s3_lake() -> None:
    settings = PipelineSettings()
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key.get_secret_value(),
        aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    paginator = s3.get_paginator("list_objects_v2")
    try:
        for page in paginator.paginate(Bucket=settings.s3_bucket, Prefix="raw/"):
            objs = [{"Key": obj["Key"]} for obj in page.get("Contents", []) if "Key" in obj]
            if objs:
                s3.delete_objects(Bucket=settings.s3_bucket, Delete={"Objects": objs})
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "NoSuchBucket":
            return
        raise


def main() -> int:
    dsn = os.environ["PG_DSN"]
    os.environ["DATA_SOURCE_MODE"] = "fixture"
    os.environ["HISTORY_START_DATE"] = "2023-12-01"
    os.environ["WARMUP_DAYS"] = "450"

    _reset_dw(dsn)
    _clear_s3_lake()

    # 1. Baseline 3-year-like warm-up + history slice (2022-09-07 .. 2024-02-29)
    assert (
        cli.main(
            [
                "backfill",
                "--run-id",
                "ci-backfill-1",
                "--start",
                "2022-09-07",
                "--end",
                "2024-02-29",
                "--ingestion-date",
                "2024-02-29",
                "--as-of",
                "2024-02-29T18:00:00+07:00",
            ]
        )
        == 0
    )

    with psycopg.connect(dsn) as conn:
        # IT-01: 30 tickers, zero null SMA-200 from day one (exclude VJC which halts later)
        sym_cnt = conn.execute(
            "SELECT count(DISTINCT symbol) FROM gold_marts.fct_daily_stock_metrics"
        ).fetchone()
        assert sym_cnt is not None and sym_cnt[0] == 30, f"expected 30 symbols, got {sym_cnt}"

        null_sma200 = conn.execute(
            """
            SELECT count(*)
            FROM gold_marts.fct_daily_stock_metrics
            WHERE sma_200_vnd IS NULL OR high_52w_vnd IS NULL
            """
        ).fetchone()
        assert null_sma200 is not None and null_sma200[0] == 0, f"null indicators: {null_sma200}"

        # F12 / IT-03: VJC 15-session halt gap & VCB flat candle on 2024-01-10
        vjc_resume = conn.execute(
            """
            SELECT gap_sessions, daily_return_pct, excess_return_vs_vnindex_pct,
                   previous_observation_date, trading_date
            FROM gold_marts.fct_daily_stock_metrics
            WHERE symbol = 'VJC' AND trading_date > DATE '2024-01-14'
            ORDER BY trading_date ASC
            LIMIT 1
            """
        ).fetchone()
        assert vjc_resume is not None and vjc_resume[:3] == (15, None, None), (
            f"unexpected VJC resume row: {vjc_resume}"
        )
        assert vjc_resume[3] is not None and vjc_resume[3] < vjc_resume[4], (
            f"expected previous_observation_date < trading_date: {vjc_resume}"
        )

        # Drawdown bounds & benchmark index parity checks
        dd_chk = conn.execute(
            """
            SELECT count(*) FILTER (WHERE drawdown_52w_pct IS NULL), max(drawdown_52w_pct)
            FROM gold_marts.fct_daily_stock_metrics
            """
        ).fetchone()
        assert dd_chk is not None and dd_chk[0] == 0 and float(dd_chk[1]) <= 0.0, (
            f"unexpected equity drawdown_52w_pct stats: {dd_chk}"
        )

        idx_chk = conn.execute(
            """
            SELECT count(*) FILTER (WHERE high_52w_points IS NULL OR drawdown_52w_pct IS NULL),
                   count(*) FILTER (WHERE daily_return_pct IS NOT NULL),
                   max(drawdown_52w_pct)
            FROM gold_marts.fct_daily_index_benchmarks
            """
        ).fetchone()
        assert (
            idx_chk is not None and idx_chk[0] == 0 and idx_chk[1] > 0 and float(idx_chk[2]) <= 0.0
        ), f"unexpected index benchmark stats: {idx_chk}"

        vcb_flat = conn.execute(
            """
            SELECT is_flat_candle, intraday_range_pct
            FROM gold_marts.fct_daily_stock_metrics
            WHERE symbol = 'VCB' AND trading_date = DATE '2024-01-10'
            """
        ).fetchone()
        assert vcb_flat is not None and vcb_flat[0] is True and float(vcb_flat[1]) == 0.0

        # F3: 2024-02-29 unclosed FX excluded in stg_fx_rates & forward-filled in gold_marts
        max_stg_fx = conn.execute("SELECT max(rate_date) FROM silver_stg.stg_fx_rates").fetchone()
        assert max_stg_fx is not None and max_stg_fx[0] == dt.date(2024, 2, 28)
        fx_today = conn.execute(
            """
            SELECT usd_vnd_rate, is_forward_filled, fx_staleness_days
            FROM gold_marts.fct_fx_rates_daily
            WHERE rate_date = DATE '2024-02-29'
            """
        ).fetchone()
        assert fx_today is not None and fx_today[0] is not None and fx_today[1] is True

        # IT-01: Verify volume_ratio_20d populated after 20 prior sessions & high_52w_vnd populated
        vr_cnt = conn.execute(
            """
            SELECT count(*)
            FROM gold_marts.fct_daily_stock_metrics
            WHERE volume_ratio_20d IS NULL
            """
        ).fetchone()
        assert vr_cnt == (0,), f"Expected 0 null volume_ratio_20d with 450d warmup, got {vr_cnt}"

    # 2. Capture pre-incremental baseline for F5 invariance + IT-02 T vs T+1 FX update
    freeze_date = dt.date(2024, 2, 10)
    before_freeze = _snapshot_metrics(dsn, freeze_date)

    # Run incremental daily for 2024-03-01 twice (F5 + IT-02 idempotency)
    for run_id in ("ci-daily-1", "ci-daily-1b"):
        assert (
            cli.main(
                [
                    "run-window",
                    "--run-id",
                    run_id,
                    "--mode",
                    "daily",
                    "--target-date",
                    "2024-03-01",
                    "--ingestion-date",
                    "2024-03-01",
                    "--as-of",
                    "2024-03-01T18:00:00+07:00",
                ]
            )
            == 0
        )

    after_freeze = _snapshot_metrics(dsn, freeze_date)
    assert before_freeze == after_freeze, "F5 failed: historical indicators drifted after daily run"

    # IT-02: Before next-day run, 2024-03-01 used forward-filled FX; after 2024-03-04 run,
    # 2024-03-01 receives finalized closed London FX bar cleanly
    with psycopg.connect(dsn) as conn:
        mar1_before = conn.execute(
            """
            SELECT fx_is_forward_filled, close_adj_usd
            FROM gold_marts.fct_daily_stock_metrics
            WHERE symbol = 'FPT' AND trading_date = DATE '2024-03-01'
            """
        ).fetchone()
        assert mar1_before is not None and mar1_before[0] is True

    # Verify incremental vs full-refresh hash equivalence on identical Bronze input (F5)
    inc_full_hash = _snapshot_metrics(dsn, dt.date(2024, 3, 1))
    assert cli.main(["rebuild-gold", "--full-refresh"]) == 0
    full_refresh_hash = _snapshot_metrics(dsn, dt.date(2024, 3, 1))
    assert inc_full_hash == full_refresh_hash, (
        "F5 failed: incremental build diverged from --full-refresh"
    )

    with psycopg.connect(dsn) as conn:
        dup_cnt = conn.execute(
            """
            SELECT count(*) FROM (
                SELECT symbol, trading_date, count(*)
                FROM gold_marts.fct_daily_stock_metrics
                GROUP BY 1, 2
                HAVING count(*) > 1
            ) d
            """
        ).fetchone()
        assert dup_cnt == (0,), f"IT-02 failed: duplicate rows found {dup_cnt}"

    # 3. F11: 3% synthetic price revision triggers full FPT reload & IT-02 updates Mar-01 FX
    assert (
        cli.main(
            [
                "run-window",
                "--run-id",
                "ci-daily-rev",
                "--mode",
                "daily",
                "--target-date",
                "2024-03-04",
                "--ingestion-date",
                "2024-03-04",
                "--as-of",
                "2024-03-04T18:00:00+07:00",
                "--fixture-scenario",
                "synthetic_price_revision_3pct",
            ]
        )
        == 0
    )

    with psycopg.connect(dsn) as conn:
        mar1_after = conn.execute(
            """
            SELECT fx_is_forward_filled, close_adj_usd
            FROM gold_marts.fct_daily_stock_metrics
            WHERE symbol = 'FPT' AND trading_date = DATE '2024-03-01'
            """
        ).fetchone()
        assert mar1_after is not None and mar1_after[0] is False
        assert mar1_after[1] != mar1_before[1]

    with psycopg.connect(dsn) as conn:
        rev_cnt = conn.execute(
            "SELECT count(*) FROM bronze_raw.price_revision_log WHERE symbol = 'FPT'"
        ).fetchone()
        assert rev_cnt is not None and rev_cnt[0] >= 1, f"F11 failed: {rev_cnt}"

        fpt_after = conn.execute(
            """
            SELECT close_adj_vnd
            FROM gold_marts.fct_daily_stock_metrics
            WHERE symbol = 'FPT' AND trading_date = DATE '2024-01-15'
            """
        ).fetchone()
        fpt_before = before_freeze[("FPT", dt.date(2024, 1, 15))][0]
        assert fpt_after is not None and fpt_after[0] != fpt_before, (
            "FPT reload did not update gold"
        )

        # Stretch S1/S2/S3: VJC halt reflected in fct_sector_daily_summary, membership & runs
        halted_sector = conn.execute(
            """
            SELECT halted_tickers
            FROM gold_marts.fct_sector_daily_summary
            WHERE icb_industry_name = 'Industrials' AND trading_date = DATE '2024-01-16'
            """
        ).fetchone()
        assert halted_sector == (1,), f"Expected halted VJC in Industrials, got {halted_sector}"

        mem_cnt = conn.execute(
            """
            SELECT count(*)
            FROM gold_marts.fct_daily_stock_metrics
            WHERE is_vn30_member_on_date = FALSE
            """
        ).fetchone()
        assert mem_cnt == (0,), f"Expected all VN30 seeded symbols flagged true, got {mem_cnt}"

        run_audit_cnt = conn.execute("SELECT count(*) FROM bronze_raw.pipeline_runs").fetchone()
        assert run_audit_cnt is not None and run_audit_cnt[0] >= 1

    report = {
        "status": "ok",
        "baseline_frozen_rows": len(before_freeze),
        "vjc_resume": [v.isoformat() if isinstance(v, dt.date) else v for v in vjc_resume],
        "revisions_logged_fpt": int(rev_cnt[0]),
    }
    print(json.dumps(report, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    _ = Path(".")  # keep pathlib ready for path checks
    raise SystemExit(main())
