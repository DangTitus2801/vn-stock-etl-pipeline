"""CLI entrypoint for Airflow BashOperators and local pipeline execution."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import re
import sys
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, cast

from pydantic import BaseModel

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import EquityBar
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.extractors.calendar import (
    TradingDayStatus,
    classify_trading_day,
    load_holidays_from_csv,
)
from vn_stock_etl.extractors.gateway import MarketDataGateway
from vn_stock_etl.extractors.windows import extraction_window
from vn_stock_etl.loaders.bronze import BronzeLoader
from vn_stock_etl.loaders.revisions import PriceRevision, PriceRevisionDetector
from vn_stock_etl.orchestration.dbt_runner import DbtRunnerError, run_dbt
from vn_stock_etl.publish import GOLD_TABLES, publish_gold
from vn_stock_etl.storage.lake import AppendOnlyParquetLake

_LOG = logging.getLogger("vn_stock_etl.cli")
_HOLIDAYS_SEED_PATH = Path("dbt_vn_stock/seeds/vn_market_holidays.csv")
_TICKER_PATTERN = re.compile(r"^[A-Z0-9]{3,4}$")
_LAKE_RUN_PATTERN = re.compile(r"/ingestion_date=(\d{4}-\d{2}-\d{2})/run_id=([^/]+)/")


class _RevisionLakeRecord(BaseModel):
    symbol: str
    trading_date: dt.date
    old_close_vnd: Decimal
    new_close_vnd: Decimal
    rel_diff: Decimal
    run_id: str
    detected_at: dt.datetime


def _configure_logging() -> None:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def _emit_json(payload: dict[str, object]) -> None:
    """Emit exactly one compact JSON line to stdout per §7 CLI contract."""
    sys.stdout.write(json.dumps(payload, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _parse_as_of(raw: str | None) -> dt.datetime | None:
    if not raw:
        return None
    parsed = dt.datetime.fromisoformat(raw)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=TZ_ICT)
    return parsed


def _make_bronze_loader(settings: PipelineSettings) -> BronzeLoader:
    return BronzeLoader(pg_dsn=settings.pg_dsn.get_secret_value())


def _run_dbt(settings: PipelineSettings, subcommand: str, **kwargs: Any) -> None:
    """Invoke dbt against the same database that ``settings.pg_dsn`` points to."""
    run_dbt(subcommand, connection_env=settings.dbt_env, **kwargs)


def _resolve_common_context(args: argparse.Namespace) -> tuple[str, dt.date, dt.date, str, int]:
    run_id = (
        getattr(args, "run_id", None)
        or os.getenv("AIRFLOW_RUN_ID")
        or f"local-{dt.datetime.now(TZ_ICT).isoformat()}"
    )
    raw_target = getattr(args, "target_date", None) or os.getenv("TARGET_DATE")
    target_date = (
        dt.date.fromisoformat(raw_target) if raw_target else dt.datetime.now(TZ_ICT).date()
    )
    raw_ing = getattr(args, "ingestion_date", None) or os.getenv("INGESTION_DATE")
    ingestion_date = dt.date.fromisoformat(raw_ing) if raw_ing else target_date
    raw_rt = (
        getattr(args, "mode", None)
        or os.getenv("RUN_TYPE")
        or os.getenv("PIPELINE_MODE")
        or "daily"
    )
    run_type = raw_rt.strip().lower()
    attempt = int(getattr(args, "attempt", None) or os.getenv("ATTEMPT") or "1")
    return run_id, target_date, ingestion_date, run_type, attempt


def _iter_month_chunks(
    start_date: dt.date,
    end_date: dt.date,
    chunk_months: int,
) -> list[tuple[dt.date, dt.date]]:
    chunks: list[tuple[dt.date, dt.date]] = []
    cur = start_date
    span_days = max(1, chunk_months * 30)
    while cur <= end_date:
        chunk_end = min(end_date, cur + dt.timedelta(days=span_days))
        chunks.append((cur, chunk_end))
        cur = chunk_end + dt.timedelta(days=1)
    return chunks


def _cmd_check_calendar(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    mode = (args.mode or os.getenv("PIPELINE_MODE") or "daily").strip().lower()
    raw_target = args.target_date or os.getenv("TARGET_DATE")
    target_date = (
        dt.date.fromisoformat(raw_target) if raw_target else dt.datetime.now(TZ_ICT).date()
    )
    if mode == "backfill":
        _emit_json(
            {
                "status": TradingDayStatus.TRADING.value,
                "equity_coverage": len(settings.vn30_symbols),
            }
        )
        return 0

    holidays = load_holidays_from_csv(Path(args.holidays_path))
    if target_date.weekday() >= 5:
        _emit_json({"status": TradingDayStatus.NON_TRADING.value, "equity_coverage": 0})
        return 0
    if target_date in holidays:
        _emit_json({"status": TradingDayStatus.HOLIDAY.value, "equity_coverage": 0})
        return 0

    scenario = cast(Literal["baseline", "synthetic_price_revision_3pct"], args.fixture_scenario)
    gateway = MarketDataGateway.from_settings(
        settings,
        as_of=_parse_as_of(args.as_of),
        scenario=scenario,
        holidays_path=Path(args.holidays_path),
    )
    index_bars = gateway.index(["VNINDEX"], target_date, target_date)
    equity_bars = gateway.equity(settings.vn30_symbols, target_date, target_date)
    status = classify_trading_day(
        target_date,
        index_bars,
        equity_bars,
        holidays,
        settings.min_equity_coverage,
    )
    coverage = len({b.symbol for b in equity_bars if b.trading_date == target_date})
    _emit_json({"status": status.value, "equity_coverage": coverage})
    if status in (TradingDayStatus.MISSING_DATA, TradingDayStatus.LOW_COVERAGE):
        _LOG.error(
            "Calendar check failed for %s: status=%s equity_coverage=%d",
            target_date.isoformat(),
            status.value,
            coverage,
        )
        return 1
    return 0


def _execute_extract(
    args: argparse.Namespace,
    settings: PipelineSettings,
    *,
    ctx: tuple[str, dt.date, dt.date, str, int] | None = None,
) -> dict[str, object]:
    run_id, target_date, ingestion_date, run_type, attempt = ctx or _resolve_common_context(args)
    scenario = cast(Literal["baseline", "synthetic_price_revision_3pct"], args.fixture_scenario)
    as_of = _parse_as_of(args.as_of)

    lake = AppendOnlyParquetLake.from_settings(settings)
    lake.ensure_bucket()
    loader = _make_bronze_loader(settings)

    written: dict[str, list[str]] = {"equity": [], "index": [], "fx": [], "profile": []}
    if run_type == "backfill":
        start_d = (
            dt.date.fromisoformat(args.start)
            if getattr(args, "start", None)
            else settings.warmup_start_date
        )
        end_d = dt.date.fromisoformat(args.end) if getattr(args, "end", None) else target_date
        gateway = MarketDataGateway.from_settings(
            settings,
            as_of=as_of,
            scenario=scenario,
            holidays_path=Path(args.holidays_path),
            fx_min_date=start_d - dt.timedelta(days=10),
        )
        chunk_months = int(getattr(args, "chunk_months", 12))
        chunks = _iter_month_chunks(start_d, end_d, chunk_months)
        for part_idx, (c_start, c_end) in enumerate(chunks):
            fx_start = c_start - dt.timedelta(days=10) if part_idx == 0 else c_start
            for ds, recs in (
                ("equity", gateway.equity(settings.vn30_symbols, c_start, c_end)),
                ("index", gateway.index(["VNINDEX"], c_start, c_end)),
                ("fx", gateway.fx(settings.fx_pairs, fx_start, c_end)),
            ):
                key = lake.write_batch(
                    ds,
                    recs,
                    run_id=run_id,
                    run_type="backfill",
                    ingestion_date=ingestion_date,
                    attempt=attempt,
                    part=part_idx,
                )
                if key:
                    written[ds].append(key)
        prof_key = lake.write_batch(
            "profile",
            gateway.profiles(settings.vn30_symbols),
            run_id=run_id,
            run_type="backfill",
            ingestion_date=ingestion_date,
            attempt=attempt,
            part=0,
        )
        if prof_key:
            written["profile"].append(prof_key)
        return {"window": [start_d.isoformat(), end_d.isoformat()], "objects": written}

    # daily run
    eq_start, eq_end = extraction_window(
        target_date, loader.last_loaded_date("equity"), settings.warmup_start_date
    )
    idx_start, idx_end = extraction_window(
        target_date, loader.last_loaded_date("index"), settings.warmup_start_date
    )
    fx_start, fx_end = extraction_window(
        target_date,
        loader.last_loaded_date("fx"),
        settings.warmup_start_date - dt.timedelta(days=10),
    )
    gateway = MarketDataGateway.from_settings(
        settings,
        as_of=as_of,
        scenario=scenario,
        holidays_path=Path(args.holidays_path),
    )
    # A ticker that just joined the universe has no Bronze rows yet, so it needs full history.
    loaded = loader.stored_date_ranges(settings.vn30_symbols)
    known_symbols = [s for s in settings.vn30_symbols if s in loaded]
    new_symbols = [s for s in settings.vn30_symbols if s not in loaded]
    equity_bars = [
        *gateway.equity(known_symbols, eq_start, eq_end),
        *gateway.equity(new_symbols, settings.warmup_start_date, eq_end),
    ]
    batches: tuple[tuple[str, Sequence[BaseModel]], ...] = (
        ("equity", equity_bars),
        ("index", gateway.index(["VNINDEX"], idx_start, idx_end)),
        ("fx", gateway.fx(settings.fx_pairs, fx_start, fx_end)),
        ("profile", gateway.profiles(settings.vn30_symbols)),
    )
    for ds, daily_recs in batches:
        key = lake.write_batch(
            ds,
            daily_recs,
            run_id=run_id,
            run_type="daily",
            ingestion_date=ingestion_date,
            attempt=attempt,
            part=0,
        )
        if key:
            written[ds].append(key)

    return {"window": [eq_start.isoformat(), eq_end.isoformat()], "objects": written}


def _cmd_extract(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    _emit_json(_execute_extract(args, settings))
    return 0


def _execute_detect_revisions(
    args: argparse.Namespace,
    settings: PipelineSettings,
    *,
    ctx: tuple[str, dt.date, dt.date, str, int] | None = None,
) -> dict[str, object]:
    run_id, target_date, ingestion_date, run_type, attempt = ctx or _resolve_common_context(args)
    if run_type == "backfill":
        return {"revised_symbols": [], "revisions": 0}

    lake = AppendOnlyParquetLake.from_settings(settings)
    rows = lake.read_run("equity", run_type="daily", ingestion_date=ingestion_date, run_id=run_id)
    if not rows:
        return {"revised_symbols": [], "revisions": 0}

    bars = [
        EquityBar.model_validate({k: v for k, v in r.items() if k not in {"_part", "_row_index"}})
        for r in rows
    ]
    min_d = min(b.trading_date for b in bars)
    max_d = max(b.trading_date for b in bars)
    loader = _make_bronze_loader(settings)
    stored = loader.stored_closes(settings.vn30_symbols, min_d, max_d)
    detector = PriceRevisionDetector(settings.revision_rel_tol, settings.revision_abs_tol_vnd)
    revisions = detector.detect(bars, stored)
    revised_symbols = sorted({r.symbol for r in revisions})

    if revised_symbols:
        scenario = cast(Literal["baseline", "synthetic_price_revision_3pct"], args.fixture_scenario)
        gateway = MarketDataGateway.from_settings(
            settings,
            as_of=_parse_as_of(args.as_of),
            scenario=scenario,
            holidays_path=Path(args.holidays_path),
        )
        # Cover everything Bronze holds: target_date may be older than the last loaded session.
        ranges = loader.stored_date_ranges(revised_symbols).values()
        reload_start = min([settings.warmup_start_date, *(lo for lo, _ in ranges)])
        reload_end = max([target_date, *(hi for _, hi in ranges)])
        full_bars = gateway.equity(revised_symbols, reload_start, reload_end)
        lake.write_batch(
            "equity",
            full_bars,
            run_id=run_id,
            run_type="revision_reload",
            ingestion_date=ingestion_date,
            attempt=attempt,
            part=0,
        )
        detected_at = _parse_as_of(args.as_of) or dt.datetime.now(dt.UTC)
        rev_records = [
            _RevisionLakeRecord(
                symbol=rev.symbol,
                trading_date=rev.trading_date,
                old_close_vnd=rev.old_close_vnd,
                new_close_vnd=rev.new_close_vnd,
                rel_diff=rev.rel_diff,
                run_id=run_id,
                detected_at=detected_at,
            )
            for rev in revisions
        ]
        lake.write_batch(
            "price_revisions",
            rev_records,
            run_id=run_id,
            run_type="revision_reload",
            ingestion_date=ingestion_date,
            attempt=attempt,
            part=0,
        )

    return {"revised_symbols": revised_symbols, "revisions": len(revisions)}


def _cmd_detect_revisions(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    _emit_json(_execute_detect_revisions(args, settings))
    return 0


def _revisions_from_lake(rows: Sequence[dict[str, Any]]) -> list[PriceRevision]:
    return [
        PriceRevision(
            symbol=str(r["symbol"]),
            trading_date=cast(dt.date, r["trading_date"]),
            old_close_vnd=cast(Decimal, r["old_close_vnd"]),
            new_close_vnd=cast(Decimal, r["new_close_vnd"]),
            rel_diff=cast(Decimal, r["rel_diff"]),
        )
        for r in rows
    ]


def _execute_load_bronze(
    args: argparse.Namespace,
    settings: PipelineSettings,
    *,
    revised_symbols: list[str],
    ctx: tuple[str, dt.date, dt.date, str, int] | None = None,
) -> dict[str, object]:
    run_id, _target_date, ingestion_date, run_type, _attempt = ctx or _resolve_common_context(args)
    lake = AppendOnlyParquetLake.from_settings(settings)
    loader = _make_bronze_loader(settings)

    row_counts: dict[str, int] = {}
    effective_rt = "backfill" if run_type == "backfill" else "daily"
    datasets: tuple[Literal["equity", "index", "fx", "profile"], ...] = (
        "equity",
        "index",
        "fx",
        "profile",
    )
    for ds in datasets:
        lake_rows = lake.read_run(
            ds, run_type=effective_rt, ingestion_date=ingestion_date, run_id=run_id
        )
        excl = revised_symbols if ds == "equity" else ()
        row_counts[ds] = loader.load_current(
            ds,
            lake_rows,
            run_id=run_id,
            run_type=effective_rt,
            exclude_symbols=excl,
        )

    reloaded_count = 0
    rev_rows: list[dict[str, Any]] = []
    if revised_symbols:
        reload_rows = lake.read_run(
            "equity",
            run_type="revision_reload",
            ingestion_date=ingestion_date,
            run_id=run_id,
        )
        reloaded_count = loader.reload_symbols(
            reload_rows,
            revised_symbols,
            run_id=run_id,
            run_type="revision_reload",
        )
        rev_rows = lake.read_run(
            "price_revisions",
            run_type="revision_reload",
            ingestion_date=ingestion_date,
            run_id=run_id,
        )
    revisions_logged = loader.log_revisions(
        _revisions_from_lake(rev_rows),
        run_id=run_id,
        detected_at=rev_rows[0].get("detected_at") if rev_rows else None,
    )

    summary = {
        "rows": row_counts,
        "reloaded": reloaded_count,
        "revisions_logged": revisions_logged,
    }
    loader.record_pipeline_run(
        run_id=run_id,
        command="load-bronze",
        run_type=effective_rt,
        target_date=_target_date,
        status="ok",
        summary=summary,
    )
    return summary


def _cmd_load_bronze(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    raw_rev_json = (args.revised_symbols_json or os.getenv("REVISED_SYMBOLS_JSON") or "").strip()
    revised_symbols: list[str] = json.loads(raw_rev_json) if raw_rev_json else []
    _emit_json(_execute_load_bronze(args, settings, revised_symbols=revised_symbols))
    return 0


def _parse_recompute_from(raw: str | None) -> str:
    value = (raw or "").strip()
    if not value:
        return ""
    dt.date.fromisoformat(value)
    return value


def _parse_full_refresh_symbols(raw: str | None) -> list[str]:
    text = (raw or "").strip()
    if not text:
        return []
    if text.startswith("["):
        loaded = json.loads(text)
        if not isinstance(loaded, list):
            raise ValueError("full_refresh_symbols JSON must be a list of ticker strings")
        candidates = [str(item) for item in loaded]
    else:
        candidates = [part for part in text.split(",") if part.strip()]

    validated: list[str] = []
    for sym in candidates:
        cleaned = sym.strip().upper()
        if not _TICKER_PATTERN.fullmatch(cleaned):
            raise ValueError(f"Invalid ticker symbol in full_refresh_symbols: {sym!r}")
        if cleaned not in validated:
            validated.append(cleaned)
    return validated


def _dbt_vars(
    settings: PipelineSettings,
    *,
    recompute_from: str = "",
    full_refresh_symbols: Sequence[str] = (),
) -> dict[str, object]:
    vars_dict: dict[str, object] = {
        "history_start_date": settings.history_start_date.isoformat(),
        "warmup_start_date": settings.warmup_start_date.isoformat(),
        "lookback_calendar_days": settings.warmup_days,
        "max_fx_staleness_days": settings.max_fx_staleness_days,
        "data_source_mode": settings.data_source_mode,
    }
    if recompute_from:
        vars_dict["recompute_from_date"] = recompute_from
    if full_refresh_symbols:
        vars_dict["full_refresh_symbols"] = list(full_refresh_symbols)
    return vars_dict


def _parse_tables(raw: str | None) -> tuple[str, ...]:
    text = (raw or "").strip()
    if not text:
        return GOLD_TABLES
    if text.startswith("["):
        loaded = json.loads(text)
        if not isinstance(loaded, list):
            raise ValueError("--tables JSON must be a list of table names")
        return tuple(str(item).strip() for item in loaded if str(item).strip())
    return tuple(part.strip() for part in text.split(",") if part.strip())


def _cmd_dbt(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    if args.cmd == "freshness":
        return _run_source_freshness(args, settings)
    recompute_from = _parse_recompute_from(
        args.recompute_from if args.recompute_from is not None else os.getenv("RECOMPUTE_FROM_DATE")
    )
    raw_frs = (
        args.full_refresh_symbols
        if args.full_refresh_symbols is not None
        else os.getenv("FULL_REFRESH_SYMBOLS_JSON")
    )
    full_refresh_symbols = _parse_full_refresh_symbols(raw_frs)
    vars_dict = _dbt_vars(
        settings,
        recompute_from=recompute_from,
        full_refresh_symbols=full_refresh_symbols,
    )

    _run_dbt(
        settings,
        args.cmd,
        project_src=Path(args.project_dir),
        select=args.select,
        vars_dict=vars_dict,
        full_refresh=bool(args.full_refresh),
    )
    _emit_json(
        {
            "command": args.cmd,
            "select": args.select,
            "recompute_from_date": recompute_from or None,
            "full_refresh_symbols": full_refresh_symbols,
            "status": "ok",
        }
    )
    return 0


def _run_source_freshness(args: argparse.Namespace, settings: PipelineSettings) -> int:
    """Run `dbt source freshness` on Bronze; fixture timestamps are synthetic, so skip there."""
    select = args.select or "source:bronze_raw"
    if settings.data_source_mode == "fixture":
        _emit_json(
            {
                "command": "freshness",
                "select": select,
                "status": "skipped",
                "reason": "fixture mode uses synthetic _extracted_at",
            }
        )
        return 0
    _run_dbt(
        settings,
        "source freshness",
        project_src=Path(args.project_dir),
        select=select,
        vars_dict=_dbt_vars(settings),
    )
    _emit_json({"command": "freshness", "select": select, "status": "ok"})
    return 0


def _cmd_publish(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    tables = _parse_tables(args.tables)
    counts = publish_gold(
        settings.pg_dsn.get_secret_value(),
        tables=tables,
        staging_schema=args.staging_schema,
        mart_schema=args.mart_schema,
    )
    _emit_json({"published": counts})
    return 0


def _cmd_run_window(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    ctx = _resolve_common_context(args)
    _run_id, _target_date, _ing_date, run_type, _attempt = ctx
    ext_res = _execute_extract(args, settings, ctx=ctx)
    rev_res = _execute_detect_revisions(args, settings, ctx=ctx)
    revised_symbols = cast(list[str], rev_res["revised_symbols"])
    bronze_res = _execute_load_bronze(args, settings, revised_symbols=revised_symbols, ctx=ctx)

    window_vals = cast(list[str], ext_res["window"])
    recompute_from = _parse_recompute_from(args.recompute_from)
    if not recompute_from and run_type != "backfill":
        recompute_from = window_vals[0]

    vars_dict = _dbt_vars(
        settings,
        recompute_from=recompute_from,
        full_refresh_symbols=revised_symbols,
    )
    project_src = Path(args.project_dir)
    _run_dbt(settings, "seed", project_src=project_src, vars_dict=vars_dict)
    _run_dbt(
        settings,
        "build",
        project_src=project_src,
        select="+tag:silver",
        vars_dict=vars_dict,
    )
    _run_dbt(
        settings,
        "run",
        project_src=project_src,
        select="tag:gold",
        vars_dict=vars_dict,
        full_refresh=(run_type == "backfill"),
    )
    _run_dbt(
        settings,
        "test",
        project_src=project_src,
        select="tag:gold",
        vars_dict=vars_dict,
    )
    tables = _parse_tables(args.tables)
    published = publish_gold(settings.pg_dsn.get_secret_value(), tables=tables)
    _emit_json(
        {
            "window": window_vals,
            "revised_symbols": revised_symbols,
            "bronze": bronze_res["rows"],
            "published": published,
        }
    )
    return 0


def _cmd_backfill(args: argparse.Namespace) -> int:
    args.mode = "backfill"
    return _cmd_run_window(args)


def _cmd_rebuild_gold(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    recompute_from = _parse_recompute_from(args.recompute_from)
    full_refresh_symbols = _parse_full_refresh_symbols(args.full_refresh_symbols)
    vars_dict = _dbt_vars(
        settings,
        recompute_from=recompute_from,
        full_refresh_symbols=full_refresh_symbols,
    )
    _run_dbt(
        settings,
        "run",
        project_src=Path(args.project_dir),
        select="tag:gold",
        vars_dict=vars_dict,
        full_refresh=bool(args.full_refresh),
    )
    _run_dbt(
        settings,
        "test",
        project_src=Path(args.project_dir),
        select="tag:gold",
        vars_dict=vars_dict,
    )
    published = publish_gold(settings.pg_dsn.get_secret_value(), tables=_parse_tables(args.tables))
    _emit_json(
        {
            "status": "ok",
            "full_refresh": bool(args.full_refresh),
            "published": published,
        }
    )
    return 0


def _replay_price_revisions(
    lake: AppendOnlyParquetLake, loader: BronzeLoader, replay_run_id: str
) -> int:
    """Restore bronze_raw.price_revision_log from the lake's price_revisions objects."""
    logged = loader.log_revisions([], run_id=replay_run_id)  # creates the table
    for key, rows in lake.read_dataset_objects("price_revisions"):
        match = _LAKE_RUN_PATTERN.search(key)
        if not rows or match is None:
            continue
        # Objects written before run_id/detected_at were stored only carry them in the key.
        ingested = dt.datetime.combine(
            dt.date.fromisoformat(match.group(1)), dt.time(), tzinfo=TZ_ICT
        )
        logged += loader.log_revisions(
            _revisions_from_lake(rows),
            run_id=str(rows[0].get("run_id") or match.group(2)),
            detected_at=rows[0].get("detected_at") or ingested,
        )
    return logged


def _replay_profile_history(
    settings: PipelineSettings, loader: BronzeLoader, project_src: Path
) -> int:
    """Rebuild SCD2 company versions by snapshotting Bronze as of each profile change."""
    if loader.has_profile_snapshot():
        return 0
    base_vars = _dbt_vars(settings)
    _run_dbt(settings, "run", project_src=project_src, select="staging", vars_dict=base_vars)
    replayed = 0
    for as_of in loader.profile_change_dates():
        try:
            _run_dbt(
                settings,
                "build",
                project_src=project_src,
                select="stg_company_profiles snp_company_profiles",
                vars_dict={**base_vars, "profile_as_of_date": as_of.isoformat()},
            )
        except DbtRunnerError:
            # Gate 1 rejected this day's profiles when they were first loaded, too.
            _LOG.warning("Skipped profile snapshot as of %s: Gate 1 failed", as_of.isoformat())
            continue
        replayed += 1
    return replayed


def _cmd_rebuild_from_lake(args: argparse.Namespace) -> int:
    settings = PipelineSettings()
    run_id = args.run_id or f"replay-{dt.datetime.now(TZ_ICT).isoformat()}"
    lake = AppendOnlyParquetLake.from_settings(settings)
    loader = _make_bronze_loader(settings)

    specs: tuple[tuple[Literal["equity", "index", "fx", "profile"], tuple[str, ...]], ...] = (
        ("equity", ("symbol", "trading_date")),
        ("index", ("index_code", "trading_date")),
        ("fx", ("base_currency", "quote_currency", "rate_date")),
        ("profile", ("symbol", "extracted_at")),
    )
    row_counts: dict[str, int] = {}
    for ds, pk_fields in specs:
        history_rows = lake.read_dataset_history(ds, pk_fields)
        row_counts[ds] = loader.load_current(
            ds,
            history_rows,
            run_id=run_id,
            run_type="replay",
        )
    revisions_logged = _replay_price_revisions(lake, loader, run_id)

    vars_dict = _dbt_vars(settings)
    project_src = Path(args.project_dir)
    _run_dbt(settings, "seed", project_src=project_src, vars_dict=vars_dict)
    profile_snapshots = _replay_profile_history(settings, loader, project_src)
    _run_dbt(
        settings,
        "build",
        project_src=project_src,
        select="+tag:silver",
        vars_dict=vars_dict,
    )
    _run_dbt(
        settings,
        "run",
        project_src=project_src,
        select="tag:gold",
        vars_dict=vars_dict,
        full_refresh=True,
    )
    _run_dbt(
        settings,
        "test",
        project_src=project_src,
        select="tag:gold",
        vars_dict=vars_dict,
    )
    published = publish_gold(settings.pg_dsn.get_secret_value(), tables=_parse_tables(args.tables))
    loader.record_pipeline_run(
        run_id=run_id,
        command="rebuild-from-lake",
        run_type="replay",
        target_date=None,
        status="ok",
        summary={"bronze": row_counts, "published": published},
    )
    _emit_json(
        {
            "run_id": run_id,
            "bronze": row_counts,
            "revisions_logged": revisions_logged,
            "profile_snapshots": profile_snapshots,
            "published": published,
        }
    )
    return 0


def _add_common_args(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument("--run-id", default=None)
    subparser.add_argument("--target-date", default=None)
    subparser.add_argument("--ingestion-date", default=None)
    subparser.add_argument("--mode", choices=["daily", "backfill"], default=None)
    subparser.add_argument("--attempt", type=int, default=None)
    subparser.add_argument("--holidays-path", default=str(_HOLIDAYS_SEED_PATH))
    subparser.add_argument("--as-of", default=None)
    subparser.add_argument(
        "--fixture-scenario",
        choices=["baseline", "synthetic_price_revision_3pct"],
        default="baseline",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="vn-stock-etl")
    sub = parser.add_subparsers(dest="command", required=True)

    cal = sub.add_parser("check-calendar", help="Check if target_date is a valid trading session.")
    _add_common_args(cal)

    ext = sub.add_parser("extract", help="Extract market feeds into append-only Parquet lake.")
    _add_common_args(ext)
    ext.add_argument("--start", default=None)
    ext.add_argument("--end", default=None)
    ext.add_argument("--chunk-months", type=int, default=12)

    rev = sub.add_parser(
        "detect-revisions", help="Detect historical close revisions and stage full ticker reloads."
    )
    _add_common_args(rev)

    ld = sub.add_parser("load-bronze", help="Load lake runs into PostgreSQL bronze_raw via dlt.")
    _add_common_args(ld)
    ld.add_argument("--revised-symbols-json", default=None)

    dbt_cmd = sub.add_parser("dbt", help="Execute dbt command in isolated temporary workspace.")
    dbt_cmd.add_argument(
        "--cmd",
        required=True,
        choices=["seed", "run", "test", "snapshot", "build", "freshness"],
    )
    dbt_cmd.add_argument("--select", default=None)
    dbt_cmd.add_argument("--full-refresh", action="store_true")
    dbt_cmd.add_argument("--recompute-from", default=None)
    dbt_cmd.add_argument("--full-refresh-symbols", default=None)
    dbt_cmd.add_argument("--project-dir", default="dbt_vn_stock")

    pub = sub.add_parser("publish", help="Atomically publish gold_staging tables to gold_marts.")
    pub.add_argument("--tables", default=None)
    pub.add_argument("--staging-schema", default="gold_staging")
    pub.add_argument("--mart-schema", default="gold_marts")

    rw = sub.add_parser("run-window", help="Execute full end-to-end window locally.")
    _add_common_args(rw)
    rw.add_argument("--start", default=None)
    rw.add_argument("--end", default=None)
    rw.add_argument("--chunk-months", type=int, default=12)
    rw.add_argument("--recompute-from", default=None)
    rw.add_argument("--tables", default=None)
    rw.add_argument("--project-dir", default="dbt_vn_stock")

    bf = sub.add_parser("backfill", help="Run multi-year historical backfill end-to-end.")
    _add_common_args(bf)
    bf.add_argument("--start", default=None)
    bf.add_argument("--end", default=None)
    bf.add_argument("--chunk-months", type=int, default=12)
    bf.add_argument("--recompute-from", default=None)
    bf.add_argument("--tables", default=None)
    bf.add_argument("--project-dir", default="dbt_vn_stock")

    rg = sub.add_parser("rebuild-gold", help="Rebuild gold_staging and publish gold_marts.")
    rg.add_argument(
        "--full-refresh",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Full-refresh Gold (default). Use --no-full-refresh for an incremental rebuild.",
    )
    rg.add_argument("--recompute-from", default=None)
    rg.add_argument("--full-refresh-symbols", default=None)
    rg.add_argument("--tables", default=None)
    rg.add_argument("--project-dir", default="dbt_vn_stock")

    rfl = sub.add_parser(
        "rebuild-from-lake",
        help="Replay Bronze, SCD2 history and Gold from the immutable S3 Parquet lake.",
    )
    rfl.add_argument("--run-id", default=None)
    rfl.add_argument("--tables", default=None)
    rfl.add_argument("--project-dir", default="dbt_vn_stock")

    return parser


def main(argv: list[str] | None = None) -> int:
    _configure_logging()
    args = build_parser().parse_args(argv)
    handlers: dict[str, Any] = {
        "check-calendar": _cmd_check_calendar,
        "extract": _cmd_extract,
        "detect-revisions": _cmd_detect_revisions,
        "load-bronze": _cmd_load_bronze,
        "dbt": _cmd_dbt,
        "publish": _cmd_publish,
        "run-window": _cmd_run_window,
        "backfill": _cmd_backfill,
        "rebuild-gold": _cmd_rebuild_gold,
        "rebuild-from-lake": _cmd_rebuild_from_lake,
    }
    handler = handlers.get(args.command)
    if handler is None:
        return 2
    return int(handler(args))


if __name__ == "__main__":
    raise SystemExit(main())
