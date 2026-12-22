"""Unit tests for Task 5 CLI commands (JSON contract, env XCom, backfill no-op)."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
import pytest
from moto import mock_aws
from pydantic import BaseModel

from vn_stock_etl import cli
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.orchestration.dbt_runner import DbtRunnerError
from vn_stock_etl.storage.lake import AppendOnlyParquetLake, sanitize_run_id


def _configure_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("S3_ENDPOINT_URL", "https://s3.amazonaws.com")
    monkeypatch.setenv("S3_BUCKET", "vn-market-lake")
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.setenv("AIRFLOW_RUN_ID", "manual__2026-12-04T11:00:00+00:00")
    monkeypatch.setenv("TARGET_DATE", "2026-12-04")
    monkeypatch.setenv("INGESTION_DATE", "2026-12-04")
    monkeypatch.setenv("RUN_TYPE", "daily")
    monkeypatch.setenv("ATTEMPT", "1")


@mock_aws
def test_cli_extract_detect_revisions_and_load_bronze_contracts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure_env(monkeypatch, tmp_path)
    s3 = boto3.client("s3", region_name="us-east-1")
    monkeypatch.setattr(
        AppendOnlyParquetLake,
        "from_settings",
        classmethod(lambda cls, _s: AppendOnlyParquetLake(s3_client=s3, bucket="vn-market-lake")),
    )

    # Stub BronzeLoader DB queries/loads for unit contract test
    class _FakeLoader:
        def __init__(self, **_kwargs: Any) -> None:
            self.calls: list[tuple[str, Any]] = []

        def last_loaded_date(self, _ds: str) -> dt.date | None:
            return dt.date(2026, 12, 3)

        def stored_date_ranges(self, symbols: Any) -> dict[str, tuple[dt.date, dt.date]]:
            # LPB just joined the universe; FPT holds sessions on both sides of the usual range
            ranges = {s: (dt.date(2022, 9, 7), dt.date(2026, 12, 3)) for s in symbols if s != "LPB"}
            if "FPT" in ranges:
                ranges["FPT"] = (dt.date(2022, 9, 1), dt.date(2026, 12, 11))
            return ranges

        def stored_closes(
            self, _symbols: Any, _start: dt.date, _end: dt.date
        ) -> dict[tuple[str, dt.date], Decimal]:
            return {("FPT", dt.date(2026, 11, 25)): Decimal("10000.00")}

        def load_current(
            self,
            dataset: str,
            rows: Any,
            *,
            run_id: str,
            run_type: str,
            exclude_symbols: Any = (),
        ) -> int:
            self.calls.append((f"current:{dataset}", list(exclude_symbols)))
            return len(list(rows))

        def reload_symbols(self, rows: Any, symbols: Any, *, run_id: str, run_type: str) -> int:
            self.calls.append(("reload", list(symbols)))
            return len(list(rows))

        def log_revisions(self, revisions: Any, run_id: str, *, detected_at: Any = None) -> int:
            self.calls.append(("log_revisions", detected_at))
            return len(list(revisions))

        def record_pipeline_run(self, **kwargs: Any) -> None:
            self.calls.append(("pipeline_run", kwargs.get("command")))

    fake_loader = _FakeLoader()
    monkeypatch.setattr(cli, "_make_bronze_loader", lambda _s: fake_loader)

    # 1. extract (daily)
    assert cli.main(["extract", "--as-of", "2026-12-04T18:00:00+07:00"]) == 0
    ext_lines = capsys.readouterr().out.strip().splitlines()
    assert len(ext_lines) == 1
    ext_payload = json.loads(ext_lines[0])
    assert ext_payload["window"] == ["2026-11-20", "2026-12-04"]
    assert set(ext_payload["objects"].keys()) == {"equity", "index", "fx", "profile"}
    lake = AppendOnlyParquetLake(s3_client=s3, bucket="vn-market-lake")
    ingested, run_id = dt.date(2026, 12, 4), "manual__2026-12-04T11:00:00+00:00"
    daily = lake.read_run("equity", run_type="daily", ingestion_date=ingested, run_id=run_id)
    first_dates = {
        sym: min(r["trading_date"] for r in daily if r["symbol"] == sym) for sym in ("ACB", "LPB")
    }
    assert first_dates == {"ACB": dt.date(2026, 11, 20), "LPB": dt.date(2022, 9, 7)}

    # 2. detect-revisions (daily -> detects FPT vs 10000.00 stored)
    assert cli.main(["detect-revisions", "--as-of", "2026-12-04T18:00:00+07:00"]) == 0
    rev_lines = capsys.readouterr().out.strip().splitlines()
    assert len(rev_lines) == 1
    rev_payload = json.loads(rev_lines[0])
    assert rev_payload["revised_symbols"] == ["FPT"]
    assert rev_payload["revisions"] >= 1
    # The reload spans everything Bronze holds, even sessions after target_date
    reloaded = lake.read_run(
        "equity", run_type="revision_reload", ingestion_date=ingested, run_id=run_id
    )
    assert {r["symbol"] for r in reloaded} == {"FPT"}
    assert min(r["trading_date"] for r in reloaded) == dt.date(2022, 9, 5)
    assert max(r["trading_date"] for r in reloaded) == dt.date(2026, 12, 11)

    # 3. detect-revisions (backfill -> no-op)
    monkeypatch.setenv("RUN_TYPE", "backfill")
    assert cli.main(["detect-revisions"]) == 0
    bf_rev = json.loads(capsys.readouterr().out.strip())
    assert bf_rev == {"revised_symbols": [], "revisions": 0}

    # 4. load-bronze (daily with missing REVISED_SYMBOLS_JSON -> defaults to [])
    monkeypatch.setenv("RUN_TYPE", "daily")
    monkeypatch.delenv("REVISED_SYMBOLS_JSON", raising=False)
    assert cli.main(["load-bronze"]) == 0
    ld_default = json.loads(capsys.readouterr().out.strip())
    assert ld_default["reloaded"] == 0
    assert ld_default["revisions_logged"] == 0

    # 5. load-bronze (with REVISED_SYMBOLS_JSON=["FPT"])
    monkeypatch.setenv("REVISED_SYMBOLS_JSON", '["FPT"]')
    assert cli.main(["load-bronze"]) == 0
    ld_rev = json.loads(capsys.readouterr().out.strip())
    assert ld_rev["reloaded"] > 0
    assert ld_rev["revisions_logged"] >= 1
    as_of = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
    assert ("log_revisions", as_of) in fake_loader.calls

    # 6. backfill extract + load-bronze
    monkeypatch.setenv("RUN_TYPE", "backfill")
    monkeypatch.delenv("REVISED_SYMBOLS_JSON", raising=False)
    assert (
        cli.main(
            [
                "extract",
                "--mode",
                "backfill",
                "--start",
                "2023-12-01",
                "--end",
                "2024-12-31",
                "--chunk-months",
                "12",
            ]
        )
        == 0
    )
    bf_ext = json.loads(capsys.readouterr().out.strip())
    assert bf_ext["window"] == ["2023-12-01", "2024-12-31"]
    assert len(bf_ext["objects"]["equity"]) == 2
    assert cli.main(["load-bronze", "--mode", "backfill"]) == 0
    bf_ld = json.loads(capsys.readouterr().out.strip())
    assert bf_ld["reloaded"] == 0


@mock_aws
def test_cli_backfill_rebuild_gold_and_rebuild_from_lake(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure_env(monkeypatch, tmp_path)
    s3 = boto3.client("s3", region_name="us-east-1")
    lake = AppendOnlyParquetLake(s3_client=s3, bucket="vn-market-lake")
    lake.ensure_bucket()
    monkeypatch.setattr(AppendOnlyParquetLake, "from_settings", classmethod(lambda cls, _s: lake))

    # Objects written before run_id/detected_at were stored fall back to the key's values
    class _LegacyRevision(BaseModel):
        symbol: str
        trading_date: dt.date
        old_close_vnd: Decimal
        new_close_vnd: Decimal
        rel_diff: Decimal

    class _Revision(_LegacyRevision):
        run_id: str
        detected_at: dt.datetime

    detected = dt.datetime(2026, 12, 3, 11, 0, tzinfo=dt.UTC)
    legacy = {
        "symbol": "FPT",
        "trading_date": dt.date(2026, 12, 1),
        "old_close_vnd": Decimal("100"),
        "new_close_vnd": Decimal("97"),
        "rel_diff": Decimal("0.03"),
    }
    revisions = {
        "r-legacy": _LegacyRevision.model_validate(legacy),
        "r-new": _Revision.model_validate({**legacy, "run_id": "r-new", "detected_at": detected}),
    }
    for rid, record in revisions.items():
        lake.write_batch(
            "price_revisions",
            [record],
            run_id=rid,
            run_type="revision_reload",
            ingestion_date=dt.date(2026, 12, 2),
            attempt=1,
        )
    logged: dict[str, dt.datetime] = {}
    snapshot_exists = False

    class _FakeReplayLoader:
        def load_current(self, _ds: str, rows: Any, **_kw: Any) -> int:
            return len(list(rows))

        def log_revisions(
            self, rows: Any, run_id: str, *, detected_at: dt.datetime | None = None
        ) -> int:
            if detected_at is not None:
                logged[run_id] = detected_at
            return len(list(rows))

        def has_profile_snapshot(self) -> bool:
            return snapshot_exists

        def profile_change_dates(self) -> list[dt.date]:
            return [dt.date(2026, 12, 1), dt.date(2026, 12, 2), dt.date(2026, 12, 3)]

        def record_pipeline_run(self, **_kw: Any) -> None:
            return

    monkeypatch.setattr(cli, "_make_bronze_loader", lambda _s: _FakeReplayLoader())
    dbt_calls: list[tuple[str, str | None, bool]] = []
    monkeypatch.setattr(
        cli,
        "run_dbt",
        lambda cmd, **kw: dbt_calls.append((cmd, kw.get("select"), bool(kw.get("full_refresh")))),
    )
    monkeypatch.setattr(cli, "publish_gold", lambda _dsn, **_kw: {"dim_dates": 5})

    assert cli.main(["rebuild-gold", "--full-refresh"]) == 0
    rg_out = json.loads(capsys.readouterr().out.strip())
    assert rg_out == {"status": "ok", "full_refresh": True, "published": {"dim_dates": 5}}
    assert dbt_calls == [("run", "tag:gold", True), ("test", "tag:gold", False)]

    # Full refresh is the default; incremental rebuild must be explicit.
    dbt_calls.clear()
    assert cli.main(["rebuild-gold"]) == 0
    assert json.loads(capsys.readouterr().out.strip())["full_refresh"] is True
    assert dbt_calls[0] == ("run", "tag:gold", True)
    dbt_calls.clear()
    assert cli.main(["rebuild-gold", "--no-full-refresh"]) == 0
    assert json.loads(capsys.readouterr().out.strip())["full_refresh"] is False
    assert dbt_calls[0] == ("run", "tag:gold", False)

    snapshot_dates: list[str] = []

    def fake_replay_dbt(cmd: str, **kw: Any) -> None:
        as_of = kw["vars_dict"].get("profile_as_of_date")
        if as_of == "2026-12-02":
            raise DbtRunnerError("Gate 1 failed")
        if as_of:
            snapshot_dates.append(as_of)

    monkeypatch.setattr(cli, "run_dbt", fake_replay_dbt)
    assert cli.main(["rebuild-from-lake", "--run-id", "replay-1"]) == 0
    rfl_out = json.loads(capsys.readouterr().out.strip())
    assert rfl_out["run_id"] == "replay-1"
    assert rfl_out["published"] == {"dim_dates": 5}
    assert rfl_out["revisions_logged"] == 2
    assert logged == {
        sanitize_run_id("r-legacy"): dt.datetime(2026, 12, 2, tzinfo=TZ_ICT),
        "r-new": detected,
    }
    assert rfl_out["profile_snapshots"] == 2
    assert snapshot_dates == ["2026-12-01", "2026-12-03"]

    # An existing snapshot already holds the observed history and is left alone
    snapshot_exists = True
    assert cli.main(["rebuild-from-lake", "--run-id", "replay-2"]) == 0
    assert json.loads(capsys.readouterr().out.strip())["profile_snapshots"] == 0
    assert snapshot_dates == ["2026-12-01", "2026-12-03"]

    monkeypatch.setattr(
        cli,
        "_execute_extract",
        lambda *_a, **_kw: {"window": ["2024-01-01", "2024-01-31"], "objects": {}},
    )
    monkeypatch.setattr(
        cli,
        "_execute_detect_revisions",
        lambda *_a, **_kw: {"revised_symbols": [], "revisions": 0},
    )
    monkeypatch.setattr(
        cli,
        "_execute_load_bronze",
        lambda *_a, **_kw: {"rows": {"equity": 10}, "reloaded": 0, "revisions_logged": 0},
    )
    assert cli.main(["backfill", "--start", "2024-01-01", "--end", "2024-01-31"]) == 0
    bf_out = json.loads(capsys.readouterr().out.strip())
    assert bf_out["bronze"] == {"equity": 10}


def test_dbt_vars_propagates_warmup_days(monkeypatch: pytest.MonkeyPatch) -> None:
    from vn_stock_etl.config import PipelineSettings

    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    monkeypatch.setenv("WARMUP_DAYS", "500")
    settings = PipelineSettings(_env_file=None)
    dbt_vars = cli._dbt_vars(settings, recompute_from="2024-01-10", full_refresh_symbols=["FPT"])
    assert dbt_vars["lookback_calendar_days"] == 500
    assert dbt_vars["recompute_from_date"] == "2024-01-10"
    assert dbt_vars["full_refresh_symbols"] == ["FPT"]
