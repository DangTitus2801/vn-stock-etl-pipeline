"""Atomic Write-Audit-Publish promoter from gold_staging to gold_marts."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

import psycopg
from psycopg import sql

GOLD_TABLES: tuple[str, ...] = (
    "dim_dates",
    "dim_companies",
    "fct_fx_rates_daily",
    "fct_daily_index_benchmarks",
    "fct_daily_stock_metrics",
    "fct_sector_daily_summary",
)

_ALLOWED_TABLES = frozenset(GOLD_TABLES)
_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

_COL_QUERY = """
SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = %s
  AND c.relname = %s
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
"""


class SchemaDriftError(RuntimeError):
    """Raised when gold_staging and gold_marts schemas diverge during publish."""


def _validate_schema(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid PostgreSQL schema identifier: {name!r}")
    return name


def _validate_tables(tables: Sequence[str]) -> list[str]:
    validated: list[str] = []
    for tbl in tables:
        cleaned = tbl.strip()
        if cleaned not in _ALLOWED_TABLES:
            raise ValueError(f"Unsupported gold table: {tbl!r}")
        if cleaned not in validated:
            validated.append(cleaned)
    if not validated:
        raise ValueError("At least one gold table must be specified for publish")
    return validated


def _fetch_columns(conn: psycopg.Connection[Any], schema: str, table: str) -> list[tuple[str, str]]:
    rows = conn.execute(_COL_QUERY, (schema, table)).fetchall()
    return [(str(r[0]), str(r[1])) for r in rows]


def publish_gold(
    pg_dsn: str,
    *,
    tables: Sequence[str] = GOLD_TABLES,
    staging_schema: str = "gold_staging",
    mart_schema: str = "gold_marts",
    bi_reader_role: str | None = "bi_reader",
) -> dict[str, int]:
    """Verify staging-vs-mart schemas and atomically publish tables into gold_marts."""
    stg = _validate_schema(staging_schema)
    mart = _validate_schema(mart_schema)
    target_tables = _validate_tables(tables)
    if bi_reader_role is not None:
        _validate_schema(bi_reader_role)

    counts: dict[str, int] = {}
    with psycopg.connect(pg_dsn) as conn:
        has_bi_role = (
            bi_reader_role is not None
            and conn.execute(
                "SELECT 1 FROM pg_roles WHERE rolname = %s", (bi_reader_role,)
            ).fetchone()
            is not None
        )
        if has_bi_role and bi_reader_role is not None:
            conn.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                    sql.Identifier(mart), sql.Identifier(bi_reader_role)
                )
            )

        for tbl in target_tables:
            stg_cols = _fetch_columns(conn, stg, tbl)
            if not stg_cols:
                raise SchemaDriftError(
                    f"Schema drift detected: staging table {stg}.{tbl} does not exist"
                )

            conn.execute(
                sql.SQL(
                    "CREATE TABLE IF NOT EXISTS {}.{} "
                    "(LIKE {}.{} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
                ).format(
                    sql.Identifier(mart),
                    sql.Identifier(tbl),
                    sql.Identifier(stg),
                    sql.Identifier(tbl),
                )
            )

            mart_cols = _fetch_columns(conn, mart, tbl)
            if stg_cols != mart_cols:
                raise SchemaDriftError(
                    f"Schema drift detected for {mart}.{tbl}: "
                    f"staging={stg_cols!r} mart={mart_cols!r}"
                )

            col_idents = sql.SQL(", ").join(sql.Identifier(col_name) for col_name, _ in stg_cols)
            conn.execute(
                sql.SQL("DELETE FROM {}.{}").format(sql.Identifier(mart), sql.Identifier(tbl))
            )
            cur = conn.execute(
                sql.SQL("INSERT INTO {}.{} ({}) SELECT {} FROM {}.{}").format(
                    sql.Identifier(mart),
                    sql.Identifier(tbl),
                    col_idents,
                    col_idents,
                    sql.Identifier(stg),
                    sql.Identifier(tbl),
                )
            )
            counts[tbl] = max(0, int(cur.rowcount))

            if has_bi_role and bi_reader_role is not None:
                conn.execute(
                    sql.SQL("GRANT SELECT ON {}.{} TO {}").format(
                        sql.Identifier(mart),
                        sql.Identifier(tbl),
                        sql.Identifier(bi_reader_role),
                    )
                )

    with psycopg.connect(pg_dsn, autocommit=True) as vac_conn:
        for tbl in target_tables:
            vac_conn.execute(
                sql.SQL("VACUUM (ANALYZE) {}.{}").format(sql.Identifier(mart), sql.Identifier(tbl))
            )

    return counts
