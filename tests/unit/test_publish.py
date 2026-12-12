"""Unit tests for atomic gold_staging -> gold_marts schema-checked publisher."""

from __future__ import annotations

from typing import Any

import pytest

from vn_stock_etl import cli
from vn_stock_etl.publish import GOLD_TABLES, SchemaDriftError, publish_gold


class _FakeCursor:
    def __init__(self, *, rows: list[tuple[Any, ...]] | None = None, rowcount: int = 0) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class _FakeConnection:
    def __init__(
        self,
        *,
        stg_schema: list[tuple[str, str]],
        mart_schema: list[tuple[str, str]],
        autocommit: bool = False,
        role_exists: bool = True,
    ) -> None:
        self.stg_schema = stg_schema
        self.mart_schema = mart_schema
        self.autocommit = autocommit
        self.role_exists = role_exists
        self.queries: list[str] = []
        self.committed = False
        self.rolled_back = False

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, exc_type: Any, _exc: Any, _tb: Any) -> None:
        if not self.autocommit:
            if exc_type is not None:
                self.rolled_back = True
            else:
                self.committed = True

    def execute(self, query: Any, params: Any = None) -> _FakeCursor:
        sql_text = query.as_string(None) if hasattr(query, "as_string") else str(query)
        self.queries.append(sql_text)
        if "pg_roles" in sql_text:
            return _FakeCursor(rows=[(1,)] if self.role_exists else [])
        if "pg_attribute" in sql_text:
            schema_arg = params[0] if params else ""
            if schema_arg == "gold_staging":
                return _FakeCursor(rows=self.stg_schema)
            return _FakeCursor(rows=self.mart_schema)
        if "INSERT INTO" in sql_text:
            return _FakeCursor(rowcount=42)
        return _FakeCursor()


def test_publish_gold_raises_on_unknown_table() -> None:
    with pytest.raises(ValueError, match="Unsupported gold table"):
        publish_gold("postgresql://u:p@127.0.0.1:5432/db", tables=["unknown_table"])


def test_publish_gold_rolls_back_on_schema_drift(monkeypatch: pytest.MonkeyPatch) -> None:
    tx_conn = _FakeConnection(
        stg_schema=[("symbol", "text"), ("close_adj_vnd", "numeric(18,2)")],
        mart_schema=[("symbol", "text"), ("close_adj_vnd", "double precision")],
        autocommit=False,
    )
    vac_conn = _FakeConnection(stg_schema=[], mart_schema=[], autocommit=True)
    conns = [tx_conn, vac_conn]

    def fake_connect(_dsn: str, **_kwargs: Any) -> _FakeConnection:
        return conns.pop(0)

    monkeypatch.setattr("vn_stock_etl.publish.psycopg.connect", fake_connect)

    with pytest.raises(SchemaDriftError, match="Schema drift detected"):
        publish_gold("postgresql://u:p@127.0.0.1:5432/db", tables=["dim_dates"])

    assert tx_conn.rolled_back is True
    assert tx_conn.committed is False
    assert not any("DELETE FROM" in q or "INSERT INTO" in q for q in tx_conn.queries)
    assert vac_conn.queries == []


def test_publish_gold_commits_and_vacuums_on_matching_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cols = [("date_key", "integer"), ("calendar_date", "date")]
    tx_conn = _FakeConnection(stg_schema=cols, mart_schema=cols, autocommit=False)
    vac_conn = _FakeConnection(stg_schema=[], mart_schema=[], autocommit=True)
    conns = [tx_conn, vac_conn]

    def fake_connect(_dsn: str, **_kwargs: Any) -> _FakeConnection:
        return conns.pop(0)

    monkeypatch.setattr("vn_stock_etl.publish.psycopg.connect", fake_connect)

    counts = publish_gold("postgresql://u:p@127.0.0.1:5432/db", tables=["dim_dates"])
    assert counts == {"dim_dates": 42}
    assert tx_conn.committed is True
    assert tx_conn.rolled_back is False
    assert any("CREATE TABLE IF NOT EXISTS" in q for q in tx_conn.queries)
    assert any("DELETE FROM" in q for q in tx_conn.queries)
    assert any("INSERT INTO" in q for q in tx_conn.queries)
    assert any("GRANT SELECT ON" in q for q in tx_conn.queries)
    assert any("VACUUM (ANALYZE)" in q for q in vac_conn.queries)
    assert "fct_daily_stock_metrics" in GOLD_TABLES


def test_cli_publish_and_run_window(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")

    pub_calls: list[tuple[str, ...]] = []

    def fake_publish(_dsn: str, *, tables: Any = GOLD_TABLES, **_kw: Any) -> dict[str, int]:
        pub_calls.append(tuple(tables))
        return {t: 10 for t in tables}

    monkeypatch.setattr(cli, "publish_gold", fake_publish)
    assert cli.main(["publish", "--tables", "dim_dates,dim_companies"]) == 0
    out = capsys.readouterr().out.strip()
    assert '"dim_dates":10' in out
    assert pub_calls[-1] == ("dim_dates", "dim_companies")

    monkeypatch.setattr(
        cli,
        "_execute_extract",
        lambda *_a, **_kw: {"window": ["2026-12-01", "2026-12-04"], "objects": {}},
    )
    monkeypatch.setattr(
        cli,
        "_execute_detect_revisions",
        lambda *_a, **_kw: {"revised_symbols": [], "revisions": 0},
    )
    monkeypatch.setattr(
        cli,
        "_execute_load_bronze",
        lambda *_a, **_kw: {"rows": {"equity": 30}, "reloaded": 0, "revisions_logged": 0},
    )
    dbt_cmds: list[str] = []
    monkeypatch.setattr(cli, "run_dbt", lambda cmd, **_kw: dbt_cmds.append(cmd))

    assert (
        cli.main(
            [
                "run-window",
                "--mode",
                "backfill",
                "--start",
                "2026-11-20",
                "--end",
                "2026-12-04",
                "--tables",
                "dim_dates,dim_companies,fct_daily_stock_metrics",
            ]
        )
        == 0
    )
    rw_out = capsys.readouterr().out.strip()
    assert '"equity":30' in rw_out
    assert dbt_cmds == ["seed", "build", "run", "test"]
