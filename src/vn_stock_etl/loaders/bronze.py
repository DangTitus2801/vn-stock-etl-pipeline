"""Idempotent dlt merge loaders and transactional symbol reload for bronze_raw."""

from __future__ import annotations

import datetime as dt
import os
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import dlt
import psycopg
from dlt.common.schema.typing import TSchemaContractDict, TTableSchemaColumns
from dlt.destinations import postgres as dlt_postgres
from psycopg import sql

from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.loaders.revisions import PriceRevision

BronzeDataset = Literal["equity", "index", "fx", "profile"]


class ReloadCoverageError(RuntimeError):
    """Raised when a symbol reload would drop sessions that Bronze already holds."""


@dataclass(frozen=True)
class BronzeTableSpec:
    """Declarative Bronze table contract used for dlt merge and dedup."""

    table_name: str
    primary_key: tuple[str, ...]
    date_column: str
    columns: TTableSchemaColumns


_SYS_COLS: TTableSchemaColumns = {
    "_source": {"data_type": "text", "nullable": False},
    "_extracted_at": {"data_type": "timestamp", "nullable": False},
    "_run_id": {"data_type": "text", "nullable": False},
    "_run_type": {"data_type": "text", "nullable": False},
}


BRONZE_SCHEMAS: dict[str, BronzeTableSpec] = {
    "raw_equity_ohlcv": BronzeTableSpec(
        table_name="raw_equity_ohlcv",
        primary_key=("symbol", "trading_date"),
        date_column="trading_date",
        columns={
            "symbol": {"data_type": "text", "nullable": False},
            "trading_date": {"data_type": "date", "nullable": False},
            "open_vnd": {"data_type": "decimal", "precision": 18, "scale": 2, "nullable": False},
            "high_vnd": {"data_type": "decimal", "precision": 18, "scale": 2, "nullable": False},
            "low_vnd": {"data_type": "decimal", "precision": 18, "scale": 2, "nullable": False},
            "close_vnd": {"data_type": "decimal", "precision": 18, "scale": 2, "nullable": False},
            "volume": {"data_type": "bigint", "nullable": False},
            **_SYS_COLS,
        },
    ),
    "raw_index_ohlcv": BronzeTableSpec(
        table_name="raw_index_ohlcv",
        primary_key=("index_code", "trading_date"),
        date_column="trading_date",
        columns={
            "index_code": {"data_type": "text", "nullable": False},
            "trading_date": {"data_type": "date", "nullable": False},
            "open_points": {
                "data_type": "decimal",
                "precision": 12,
                "scale": 2,
                "nullable": False,
            },
            "high_points": {
                "data_type": "decimal",
                "precision": 12,
                "scale": 2,
                "nullable": False,
            },
            "low_points": {
                "data_type": "decimal",
                "precision": 12,
                "scale": 2,
                "nullable": False,
            },
            "close_points": {
                "data_type": "decimal",
                "precision": 12,
                "scale": 2,
                "nullable": False,
            },
            "volume": {"data_type": "bigint", "nullable": False},
            **_SYS_COLS,
        },
    ),
    "raw_fx_rates": BronzeTableSpec(
        table_name="raw_fx_rates",
        primary_key=("base_currency", "quote_currency", "rate_date"),
        date_column="rate_date",
        columns={
            "base_currency": {"data_type": "text", "nullable": False},
            "quote_currency": {"data_type": "text", "nullable": False},
            "rate_date": {"data_type": "date", "nullable": False},
            "rate": {"data_type": "decimal", "precision": 18, "scale": 6, "nullable": False},
            **_SYS_COLS,
        },
    ),
    "raw_company_profiles": BronzeTableSpec(
        table_name="raw_company_profiles",
        primary_key=("symbol", "extracted_date"),
        date_column="extracted_date",
        columns={
            "symbol": {"data_type": "text", "nullable": False},
            "extracted_date": {"data_type": "date", "nullable": False},
            "name_vi": {"data_type": "text", "nullable": True},
            "name_en": {"data_type": "text", "nullable": True},
            "exchange_code": {"data_type": "text", "nullable": True},
            "icb_industry_code": {"data_type": "text", "nullable": True},
            "icb_industry_name": {"data_type": "text", "nullable": True},
            **_SYS_COLS,
        },
    ),
    "price_revision_log": BronzeTableSpec(
        table_name="price_revision_log",
        primary_key=("symbol", "trading_date", "run_id"),
        date_column="trading_date",
        columns={
            "symbol": {"data_type": "text", "nullable": False},
            "trading_date": {"data_type": "date", "nullable": False},
            "run_id": {"data_type": "text", "nullable": False},
            "old_close_vnd": {
                "data_type": "decimal",
                "precision": 18,
                "scale": 2,
                "nullable": False,
            },
            "new_close_vnd": {
                "data_type": "decimal",
                "precision": 18,
                "scale": 2,
                "nullable": False,
            },
            "rel_diff": {"data_type": "decimal", "precision": 10, "scale": 6, "nullable": False},
            "detected_at": {"data_type": "timestamp", "nullable": False},
        },
    ),
}

_DATASET_TO_TABLE: dict[BronzeDataset, str] = {
    "equity": "raw_equity_ohlcv",
    "index": "raw_index_ohlcv",
    "fx": "raw_fx_rates",
    "profile": "raw_company_profiles",
}

_SCHEMA_CONTRACT: TSchemaContractDict = {
    "columns": "freeze",
    "data_type": "freeze",
}


def _row_order_key(row: Mapping[str, Any]) -> tuple[dt.datetime, int, int]:
    raw_ts = row.get("_extracted_at") or row.get("extracted_at")
    if isinstance(raw_ts, dt.datetime):
        ts = raw_ts.astimezone(dt.UTC) if raw_ts.tzinfo else raw_ts.replace(tzinfo=dt.UTC)
    else:
        ts = dt.datetime.min.replace(tzinfo=dt.UTC)
    return (ts, int(row.get("_part", 0)), int(row.get("_row_index", 0)))


def dedup_by_pk(
    rows: Sequence[Mapping[str, Any]],
    pk: Sequence[str],
) -> list[dict[str, Any]]:
    """Deduplicate rows deterministically keeping latest (_extracted_at, _part, _row_index)."""
    best: dict[tuple[Any, ...], tuple[tuple[dt.datetime, int, int], dict[str, Any]]] = {}
    for row in rows:
        key = tuple(row[col] for col in pk)
        order = _row_order_key(row)
        existing = best.get(key)
        if existing is None or order >= existing[0]:
            best[key] = (order, dict(row))
    return [entry[1] for entry in best.values()]


def _normalize_utc(ts: dt.datetime) -> dt.datetime:
    return ts.astimezone(dt.UTC) if ts.tzinfo else ts.replace(tzinfo=dt.UTC)


def serialize_bronze_row(
    dataset: BronzeDataset,
    row: Mapping[str, Any],
    *,
    run_id: str,
    run_type: str,
) -> dict[str, Any]:
    """Map domain/lake row fields into exact Bronze table columns and system metadata."""
    extracted_raw = row.get("_extracted_at") or row.get("extracted_at")
    if not isinstance(extracted_raw, dt.datetime):
        raise ValueError("Row missing datetime extracted_at")
    extracted_utc = _normalize_utc(extracted_raw)
    source = str(row.get("_source") or row.get("source") or "unknown")
    sys_meta = {
        "_source": source,
        "_extracted_at": extracted_utc,
        "_run_id": str(row.get("_run_id") or run_id),
        "_run_type": str(row.get("_run_type") or run_type),
    }

    if dataset == "equity":
        return {
            "symbol": str(row["symbol"]),
            "trading_date": row["trading_date"],
            "open_vnd": row["open_vnd"],
            "high_vnd": row["high_vnd"],
            "low_vnd": row["low_vnd"],
            "close_vnd": row["close_vnd"],
            "volume": int(row["volume"]),
            **sys_meta,
        }
    if dataset == "index":
        return {
            "index_code": str(row["index_code"]),
            "trading_date": row["trading_date"],
            "open_points": row["open_points"],
            "high_points": row["high_points"],
            "low_points": row["low_points"],
            "close_points": row["close_points"],
            "volume": int(row["volume"]),
            **sys_meta,
        }
    if dataset == "fx":
        return {
            "base_currency": str(row["base_currency"]),
            "quote_currency": str(row["quote_currency"]),
            "rate_date": row["rate_date"],
            "rate": row["rate"],
            **sys_meta,
        }
    extracted_date = row.get("extracted_date") or extracted_utc.astimezone(TZ_ICT).date()
    return {
        "symbol": str(row["symbol"]),
        "extracted_date": extracted_date,
        "name_vi": row.get("name_vi"),
        "name_en": row.get("name_en"),
        "exchange_code": row.get("exchange_code"),
        "icb_industry_code": row.get("icb_industry_code"),
        "icb_industry_name": row.get("icb_industry_name"),
        **sys_meta,
    }


def _default_pipelines_dir() -> Path:
    configured = os.getenv("DLT_DATA_DIR")
    if configured:
        return Path(configured)
    return Path(tempfile.gettempdir()) / "vn_stock_dlt"


class BronzeLoader:
    """Loads deduplicated market datasets into PostgreSQL bronze_raw via dlt merge."""

    def __init__(
        self,
        *,
        pg_dsn: str,
        pipelines_dir: Path | None = None,
    ) -> None:
        self._pg_dsn = pg_dsn
        self._pipelines_dir = pipelines_dir or _default_pipelines_dir()

    def _build_pipeline(self, pipeline_name: str) -> dlt.Pipeline:
        self._pipelines_dir.mkdir(parents=True, exist_ok=True)
        return dlt.pipeline(
            pipeline_name=pipeline_name,
            destination=dlt_postgres(credentials=self._pg_dsn),
            dataset_name="bronze_raw",
            pipelines_dir=str(self._pipelines_dir),
        )

    def _run_dlt_resource(
        self,
        *,
        pipeline_name: str,
        table_name: str,
        spec: BronzeTableSpec,
        records: list[dict[str, Any]] | Iterator[Any],
        disposition: Literal["merge", "replace"],
        recreate_table: bool = False,
    ) -> None:
        if disposition == "merge":
            resource = dlt.resource(
                records,
                name=table_name,
                write_disposition="merge",
                primary_key=list(spec.primary_key),
                columns=spec.columns,
                schema_contract=_SCHEMA_CONTRACT,
            )
        else:
            resource = dlt.resource(
                records,
                name=table_name,
                write_disposition="replace",
                columns=spec.columns,
                schema_contract=_SCHEMA_CONTRACT,
            )

        pipeline = self._build_pipeline(pipeline_name)
        if pipeline.has_pending_data:
            # run() would load the leftovers of a failed attempt and silently ignore these records.
            pipeline = pipeline.drop()
        if recreate_table:
            pipeline.run(resource, refresh="drop_sources")
        else:
            pipeline.run(resource)

    def load_current(
        self,
        dataset: BronzeDataset,
        rows: Sequence[Mapping[str, Any]],
        *,
        run_id: str = "manual",
        run_type: str = "daily",
        exclude_symbols: Sequence[str] = (),
    ) -> int:
        """Deduplicate batch by PK and merge into bronze_raw current-state table."""
        table_name = _DATASET_TO_TABLE[dataset]
        spec = BRONZE_SCHEMAS[table_name]
        excluded = {s.strip().upper() for s in exclude_symbols}

        serialized = [
            {
                **serialize_bronze_row(dataset, r, run_id=run_id, run_type=run_type),
                "_part": r.get("_part", 0),
                "_row_index": r.get("_row_index", idx),
            }
            for idx, r in enumerate(rows)
            if not (
                dataset in ("equity", "profile") and str(r.get("symbol", "")).upper() in excluded
            )
        ]
        deduped = dedup_by_pk(serialized, spec.primary_key)
        clean_records = [
            {k: v for k, v in rec.items() if k not in {"_part", "_row_index"}} for rec in deduped
        ]
        if not clean_records:
            return 0
        self._run_dlt_resource(
            pipeline_name=f"bronze_{table_name}",
            table_name=table_name,
            spec=spec,
            records=clean_records,
            disposition="merge",
        )
        return len(clean_records)

    def reload_symbols(
        self,
        rows: Sequence[Mapping[str, Any]],
        symbols: Sequence[str],
        *,
        run_id: str = "manual",
        run_type: str = "revision_reload",
    ) -> int:
        """Atomically replace full equity history in bronze_raw for revised symbols only.

        Raises ``ReloadCoverageError`` before touching Bronze when the replacement does not
        span every stored session range.
        """
        target_symbols = sorted({s.strip().upper() for s in symbols if s.strip()})
        if not target_symbols:
            return 0
        spec = BRONZE_SCHEMAS["raw_equity_ohlcv"]
        filtered = [
            {
                **serialize_bronze_row("equity", r, run_id=run_id, run_type=run_type),
                "_part": r.get("_part", 0),
                "_row_index": r.get("_row_index", idx),
            }
            for idx, r in enumerate(rows)
            if str(r.get("symbol", "")).strip().upper() in target_symbols
        ]
        deduped = dedup_by_pk(filtered, spec.primary_key)
        clean_records = [
            {k: v for k, v in rec.items() if k not in {"_part", "_row_index"}} for rec in deduped
        ]
        self._assert_reload_coverage(clean_records, target_symbols)
        if not clean_records:
            return 0

        with psycopg.connect(self._pg_dsn) as conn:
            reg = conn.execute("SELECT to_regclass('bronze_raw.raw_equity_ohlcv')").fetchone()
            target_exists = reg is not None and reg[0] is not None

        if not target_exists:
            self._run_dlt_resource(
                pipeline_name="bronze_raw_equity_ohlcv",
                table_name="raw_equity_ohlcv",
                spec=spec,
                records=clean_records,
                disposition="merge",
            )
            return len(clean_records)

        temp_table = "_reload_equity_ohlcv"
        self._run_dlt_resource(
            pipeline_name="bronze_reload_equity_temp",
            table_name=temp_table,
            spec=spec,
            records=clean_records,
            disposition="replace",
            # The table is dropped after every reload, but dlt still remembers creating it.
            recreate_table=True,
        )

        with psycopg.connect(self._pg_dsn) as conn, conn.cursor() as cur:
            col_rows = cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'bronze_raw' AND table_name = 'raw_equity_ohlcv' "
                "ORDER BY ordinal_position"
            ).fetchall()
            cols = [sql.Identifier(str(c[0])) for c in col_rows]
            cols_sql = sql.SQL(", ").join(cols)
            cur.execute(
                sql.SQL("DELETE FROM bronze_raw.raw_equity_ohlcv WHERE symbol = ANY(%s)"),
                (target_symbols,),
            )
            cur.execute(
                sql.SQL(
                    "INSERT INTO bronze_raw.raw_equity_ohlcv ({cols}) "
                    "SELECT {cols} FROM bronze_raw._reload_equity_ohlcv"
                ).format(cols=cols_sql)
            )
            cur.execute(sql.SQL("DROP TABLE IF EXISTS bronze_raw._reload_equity_ohlcv"))
        return len(clean_records)

    def _assert_reload_coverage(
        self, records: Sequence[Mapping[str, Any]], symbols: Sequence[str]
    ) -> None:
        incoming: dict[str, list[dt.date]] = {}
        for rec in records:
            incoming.setdefault(str(rec["symbol"]), []).append(rec["trading_date"])
        gaps = [
            f"{sym} stored {lo}..{hi}, reload "
            + (f"{min(incoming[sym])}..{max(incoming[sym])}" if sym in incoming else "has no rows")
            for sym, (lo, hi) in sorted(self.stored_date_ranges(symbols).items())
            if sym not in incoming or min(incoming[sym]) > lo or max(incoming[sym]) < hi
        ]
        if gaps:
            raise ReloadCoverageError("Reload would drop stored sessions: " + "; ".join(gaps))

    def log_revisions(
        self,
        revisions: Sequence[PriceRevision],
        run_id: str,
        *,
        detected_at: dt.datetime | None = None,
    ) -> int:
        """Idempotently record detected price revisions keyed by (symbol, trading_date, run_id).

        Without revisions it only makes sure that the log table exists, so queries can join it.
        """
        ts = _normalize_utc(detected_at or dt.datetime.now(dt.UTC))
        spec = BRONZE_SCHEMAS["price_revision_log"]
        if not revisions and self._table_exists("bronze_raw.price_revision_log"):
            return 0
        records = [
            {
                "symbol": rev.symbol,
                "trading_date": rev.trading_date,
                "run_id": run_id,
                "old_close_vnd": rev.old_close_vnd,
                "new_close_vnd": rev.new_close_vnd,
                "rel_diff": rev.rel_diff,
                "detected_at": ts,
            }
            for rev in revisions
        ]
        self._run_dlt_resource(
            pipeline_name="bronze_price_revision_log",
            table_name="price_revision_log",
            spec=spec,
            records=records or iter([dlt.mark.materialize_table_schema()]),
            disposition="merge",
        )
        return len(records)

    def _table_exists(self, qualified: str) -> bool:
        with psycopg.connect(self._pg_dsn) as conn:
            reg = conn.execute("SELECT to_regclass(%s)", (qualified,)).fetchone()
        return reg is not None and reg[0] is not None

    def stored_date_ranges(self, symbols: Sequence[str]) -> dict[str, tuple[dt.date, dt.date]]:
        """Return first and last stored equity session per symbol; absent symbols are omitted."""
        clean_syms = [s.strip().upper() for s in symbols if s.strip()]
        if not clean_syms or not self._table_exists("bronze_raw.raw_equity_ohlcv"):
            return {}
        with psycopg.connect(self._pg_dsn) as conn:
            rows = conn.execute(
                "SELECT symbol, MIN(trading_date), MAX(trading_date) "
                "FROM bronze_raw.raw_equity_ohlcv WHERE symbol = ANY(%s) GROUP BY symbol",
                (clean_syms,),
            ).fetchall()
        return {str(sym): (lo, hi) for sym, lo, hi in rows}

    def profile_change_dates(self) -> list[dt.date]:
        """Return the dates on which any Bronze company profile first appeared or changed."""
        if not self._table_exists("bronze_raw.raw_company_profiles"):
            return []
        with psycopg.connect(self._pg_dsn) as conn:
            rows = conn.execute(
                """
                WITH versions AS (
                    SELECT
                        extracted_date,
                        attrs IS DISTINCT FROM LAG(attrs) OVER (
                            PARTITION BY symbol ORDER BY extracted_date
                        ) AS changed
                    FROM (
                        SELECT
                            symbol,
                            extracted_date,
                            ROW(
                                TRIM(name_vi), TRIM(name_en), UPPER(TRIM(exchange_code)),
                                TRIM(icb_industry_code), TRIM(icb_industry_name)
                            )::text AS attrs
                        FROM bronze_raw.raw_company_profiles
                    ) AS daily
                )
                SELECT DISTINCT extracted_date FROM versions WHERE changed ORDER BY 1
                """
            ).fetchall()
        return [r[0] for r in rows]

    def has_profile_snapshot(self) -> bool:
        """Return whether the dbt SCD2 snapshot already holds company versions."""
        if not self._table_exists("snapshots.snp_company_profiles"):
            return False
        with psycopg.connect(self._pg_dsn) as conn:
            row = conn.execute("SELECT 1 FROM snapshots.snp_company_profiles LIMIT 1").fetchone()
        return row is not None

    def stored_closes(
        self,
        symbols: Sequence[str],
        start: dt.date,
        end: dt.date,
    ) -> dict[tuple[str, dt.date], Decimal]:
        """Fetch stored Bronze equity close prices in [start, end] for revision comparison."""
        clean_syms = [s.strip().upper() for s in symbols if s.strip()]
        if not clean_syms:
            return {}
        with psycopg.connect(self._pg_dsn) as conn:
            reg = conn.execute("SELECT to_regclass('bronze_raw.raw_equity_ohlcv')").fetchone()
            if reg is None or reg[0] is None:
                return {}
            rows = conn.execute(
                "SELECT symbol, trading_date, close_vnd FROM bronze_raw.raw_equity_ohlcv "
                "WHERE symbol = ANY(%s) AND trading_date BETWEEN %s AND %s",
                (clean_syms, start, end),
            ).fetchall()
        return {(str(sym), td): Decimal(str(px)) for sym, td, px in rows}

    def last_loaded_date(self, dataset: BronzeDataset) -> dt.date | None:
        """Return max loaded business/rate date for dataset, or None if table absent/empty."""
        table_name = _DATASET_TO_TABLE[dataset]
        spec = BRONZE_SCHEMAS[table_name]
        qualified = f"bronze_raw.{table_name}"
        with psycopg.connect(self._pg_dsn) as conn:
            reg = conn.execute("SELECT to_regclass(%s)", (qualified,)).fetchone()
            if reg is None or reg[0] is None:
                return None
            query = sql.SQL("SELECT MAX({col}) FROM {tbl}").format(
                col=sql.Identifier(spec.date_column),
                tbl=sql.Identifier("bronze_raw", table_name),
            )
            res = conn.execute(query).fetchone()
        return res[0] if res and isinstance(res[0], dt.date) else None

    def record_pipeline_run(
        self,
        *,
        run_id: str,
        command: str,
        run_type: str,
        target_date: dt.date | None,
        status: str,
        summary: Mapping[str, object],
        recorded_at: dt.datetime | None = None,
    ) -> None:
        """Idempotently record a run summary in bronze_raw.pipeline_runs."""
        import json

        ts = _normalize_utc(recorded_at or dt.datetime.now(dt.UTC))
        payload = json.dumps(dict(summary), separators=(",", ":"), sort_keys=True)
        with psycopg.connect(self._pg_dsn, autocommit=True) as conn:
            conn.execute("CREATE SCHEMA IF NOT EXISTS bronze_raw")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bronze_raw.pipeline_runs (
                    run_id TEXT NOT NULL,
                    command TEXT NOT NULL,
                    run_type TEXT NOT NULL,
                    target_date DATE,
                    status TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    recorded_at TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (run_id, command)
                )
                """
            )
            conn.execute(
                """
                INSERT INTO bronze_raw.pipeline_runs (
                    run_id, command, run_type, target_date, status, summary_json, recorded_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, command) DO UPDATE SET
                    run_type = EXCLUDED.run_type,
                    target_date = EXCLUDED.target_date,
                    status = EXCLUDED.status,
                    summary_json = EXCLUDED.summary_json,
                    recorded_at = EXCLUDED.recorded_at
                """,
                (run_id, command, run_type, target_date, status, payload, ts),
            )
