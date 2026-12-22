"""Unit tests for PipelineSettings configuration contract."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from vn_stock_etl.config import DEFAULT_VN30_SYMBOLS, PipelineSettings


def _base_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://127.0.0.1:8333")
    monkeypatch.setenv("S3_ACCESS_KEY", "test_access")
    monkeypatch.setenv("S3_SECRET_KEY", "test_secret")
    monkeypatch.setenv("PG_DSN", "postgresql://etl_writer:secret@127.0.0.1:5432/vn_market_dw")


def test_settings_defaults_and_warmup_date(monkeypatch: pytest.MonkeyPatch) -> None:
    _base_env(monkeypatch)
    settings = PipelineSettings(_env_file=None)

    assert settings.data_source_mode == "fixture"
    assert settings.history_start_date == dt.date(2023, 12, 1)
    assert settings.warmup_days == 450
    assert settings.warmup_start_date == dt.date(2022, 9, 7)
    assert settings.max_fx_staleness_days == 5
    assert settings.min_equity_coverage == 32
    assert settings.fx_pairs == ("USDVND=X", "EURVND=X", "JPY=X")
    assert settings.revision_rel_tol == Decimal("0.002")
    assert settings.revision_abs_tol_vnd == Decimal("20")
    assert settings.s3_bucket == "vn-market-lake"
    assert len(settings.vn30_symbols) == 36
    assert settings.vn30_symbols == DEFAULT_VN30_SYMBOLS


def test_settings_masks_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    _base_env(monkeypatch)
    settings = PipelineSettings(_env_file=None)

    assert "test_secret" not in repr(settings)
    assert "secret@127.0.0.1" not in repr(settings)
    assert settings.s3_secret_key.get_secret_value() == "test_secret"
    assert settings.pg_dsn.get_secret_value().endswith("/vn_market_dw")


def test_settings_compose_pg_dsn_from_env_example_and_drive_dbt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("PG_DSN", "PG_HOST", "PG_PORT", "PG_DATABASE", "PG_USER", "ETL_WRITER_PASSWORD"):
        monkeypatch.delenv(name, raising=False)

    # A fresh clone only has the values of .env.example, which defines no PG_DSN
    from_example = PipelineSettings(_env_file=".env.example")
    assert from_example.pg_dsn.get_secret_value() == (
        "postgresql://etl_writer:change_me_etl_writer@127.0.0.1:5432/vn_market_dw"
    )

    # Reserved URL characters survive the round trip to dbt's connection variables
    monkeypatch.setenv("S3_ACCESS_KEY", "a")
    monkeypatch.setenv("S3_SECRET_KEY", "b")
    monkeypatch.setenv("ETL_WRITER_PASSWORD", "p@ss:w/rd#1%")
    monkeypatch.setenv("PG_HOST", "db.internal")
    monkeypatch.setenv("PG_PORT", "6543")
    assert PipelineSettings(_env_file=None).dbt_env == {
        "PG_HOST": "db.internal",
        "PG_PORT": "6543",
        "PG_DATABASE": "vn_market_dw",
        "PG_USER": "etl_writer",
        "ETL_WRITER_PASSWORD": "p@ss:w/rd#1%",
    }

    # An explicit PG_DSN wins, and dbt follows it instead of the leftover PG_* variables
    monkeypatch.setenv("PG_DSN", "postgresql://u:s3cr3t@other:5433/dw2")
    assert PipelineSettings(_env_file=None).dbt_env == {
        "PG_HOST": "other",
        "PG_PORT": "5433",
        "PG_DATABASE": "dw2",
        "PG_USER": "u",
        "ETL_WRITER_PASSWORD": "s3cr3t",
    }


def test_settings_without_database_credentials_fail_without_leaking_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _base_env(monkeypatch)
    monkeypatch.delenv("PG_DSN")
    monkeypatch.delenv("ETL_WRITER_PASSWORD", raising=False)
    with pytest.raises(ValidationError, match="set PG_DSN, or ETL_WRITER_PASSWORD") as excinfo:
        PipelineSettings(_env_file=None)
    assert "test_secret" not in str(excinfo.value)


def test_settings_loads_vn30_symbols_from_seed_csv(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _base_env(monkeypatch)
    seed_csv = tmp_path / "vn30_constituents.csv"
    seed_csv.write_text(
        "symbol,company_name_vi,company_name_en,exchange_code,icb_industry_code,icb_industry_name,as_of_date,source_note\n"
        "FPT,CTCP FPT,FPT Corp,HOSE,572010,Tech,2026-07-01,test\n"
        "VCB,Vietcombank,Vietcombank,HOSE,551010,Bank,2026-07-01,test\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("VN30_SEED_PATH", str(seed_csv))

    settings = PipelineSettings(_env_file=None)
    assert settings.vn30_symbols == ("FPT", "VCB")


def test_settings_rejects_invalid_mode_and_nonpositive_warmup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _base_env(monkeypatch)
    monkeypatch.setenv("DATA_SOURCE_MODE", "synthetic")
    with pytest.raises(ValidationError):
        PipelineSettings(_env_file=None)

    monkeypatch.setenv("DATA_SOURCE_MODE", "live")
    monkeypatch.setenv("WARMUP_DAYS", "0")
    with pytest.raises(ValidationError):
        PipelineSettings(_env_file=None)
