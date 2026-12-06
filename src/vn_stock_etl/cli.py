"""CLI entrypoint for Airflow BashOperators and local pipeline execution."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
from pathlib import Path
from typing import Literal

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.extractors.calendar import (
    TradingDayStatus,
    classify_trading_day,
    load_holidays_from_csv,
)
from vn_stock_etl.extractors.gateway import MarketDataGateway

_LOG = logging.getLogger("vn_stock_etl.cli")
_HOLIDAYS_SEED_PATH = Path("dbt_vn_stock/seeds/vn_market_holidays.csv")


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

    scenario: Literal["baseline", "synthetic_price_revision_3pct"] = args.fixture_scenario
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="vn-stock-etl")
    sub = parser.add_subparsers(dest="command", required=True)

    cal = sub.add_parser("check-calendar", help="Check if target_date is a valid trading session.")
    cal.add_argument("--target-date", default=None)
    cal.add_argument("--mode", choices=["daily", "backfill"], default=None)
    cal.add_argument("--holidays-path", default=str(_HOLIDAYS_SEED_PATH))
    cal.add_argument("--as-of", default=None)
    cal.add_argument(
        "--fixture-scenario",
        choices=["baseline", "synthetic_price_revision_3pct"],
        default="baseline",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    _configure_logging()
    args = build_parser().parse_args(argv)
    if args.command == "check-calendar":
        return _cmd_check_calendar(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
