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

from vn_stock_etl import cli
from vn_stock_etl.storage.lake import AppendOnlyParquetLake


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

        def log_revisions(self, revisions: Any, run_id: str) -> int:
            self.calls.append(("log_revisions", len(list(revisions))))
            return len(list(revisions))

    fake_loader = _FakeLoader()
    monkeypatch.setattr(cli, "_make_bronze_loader", lambda _s: fake_loader)

    # 1. extract (daily)
    assert cli.main(["extract", "--as-of", "2026-12-04T18:00:00+07:00"]) == 0
    ext_lines = capsys.readouterr().out.strip().splitlines()
    assert len(ext_lines) == 1
    ext_payload = json.loads(ext_lines[0])
    assert ext_payload["window"] == ["2026-11-20", "2026-12-04"]
    assert set(ext_payload["objects"].keys()) == {"equity", "index", "fx", "profile"}

    # 2. detect-revisions (daily -> detects FPT vs 10000.00 stored)
    assert cli.main(["detect-revisions", "--as-of", "2026-12-04T18:00:00+07:00"]) == 0
    rev_lines = capsys.readouterr().out.strip().splitlines()
    assert len(rev_lines) == 1
    rev_payload = json.loads(rev_lines[0])
    assert rev_payload["revised_symbols"] == ["FPT"]
    assert rev_payload["revisions"] >= 1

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
