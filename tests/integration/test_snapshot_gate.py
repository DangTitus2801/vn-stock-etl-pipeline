"""Integration tests for Gate 1 snapshot blocking, SCD2 observed history, and FX LOCF."""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from typing import Any

import psycopg
import pytest

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.domain.models import CompanyProfile
from vn_stock_etl.domain.time import TZ_ICT
from vn_stock_etl.extractors.calendar import load_holidays_from_csv
from vn_stock_etl.extractors.fixture import FixtureProvider
from vn_stock_etl.loaders.bronze import BronzeLoader
from vn_stock_etl.orchestration.dbt_runner import DbtRunnerError, run_dbt

pytestmark = pytest.mark.integration


def _get_pg_dsn_and_env() -> tuple[str, dict[str, str]]:
    env_file = Path(".env")
    pw = os.getenv("ETL_WRITER_PASSWORD", "")
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("ETL_WRITER_PASSWORD=") and not pw:
                pw = line.split("=", 1)[1].strip()
    dsn = os.getenv("PG_DSN") or f"postgresql://etl_writer:{pw}@127.0.0.1:5432/vn_market_dw"
    db_env = {
        "PG_HOST": os.getenv("PG_HOST", "127.0.0.1"),
        "PG_PORT": os.getenv("PG_PORT", "5432"),
        "PG_USER": os.getenv("PG_USER", "etl_writer"),
        "ETL_WRITER_PASSWORD": pw,
        "PG_DATABASE": os.getenv("PG_DATABASE", "vn_market_dw"),
    }
    return dsn, db_env


def _reset_dw_schemas(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        for schema in ("bronze_raw", "silver_stg", "snapshots", "silver_int", "gold_staging"):
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.execute(f"CREATE SCHEMA {schema} AUTHORIZATION etl_writer")


def _lake_rows_with_idx(models: list[Any]) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for idx, item in enumerate(models):
        row = dict(item.model_dump())
        row["_part"] = 0
        row["_row_index"] = idx
        rows.append(row)
    return rows


def test_gate1_blocks_snapshot_and_scd2_backdates_with_fx_locf(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn, db_env = _get_pg_dsn_and_env()
    for k, v in db_env.items():
        monkeypatch.setenv(k, v)
    _reset_dw_schemas(dsn)

    try:
        settings = PipelineSettings(
            _env_file=None, pg_dsn=dsn, s3_access_key="x", s3_secret_key="y"
        )
        holidays = load_holidays_from_csv(Path("dbt_vn_stock/seeds/vn_market_holidays.csv"))
        as_of = dt.datetime(2026, 12, 4, 18, 0, tzinfo=TZ_ICT)
        provider = FixtureProvider(symbols=settings.vn30_symbols, holidays=holidays, as_of=as_of)

        start = dt.date(2026, 11, 20)
        end = dt.date(2026, 12, 4)

        loader = BronzeLoader(pg_dsn=dsn, pipelines_dir=tmp_path / "dlt")
        loader.load_current(
            "equity",
            _lake_rows_with_idx(provider.fetch_equity_bars(settings.vn30_symbols, start, end)),
            run_id="r1",
            run_type="daily",
        )
        loader.load_current(
            "index",
            _lake_rows_with_idx(provider.fetch_index_bars(["VNINDEX"], start, end)),
            run_id="r1",
            run_type="daily",
        )
        loader.load_current(
            "fx",
            _lake_rows_with_idx(provider.fetch_fx_rates(settings.fx_pairs, start, end)),
            run_id="r1",
            run_type="daily",
        )

        all_profiles = provider.fetch_company_profiles(settings.vn30_symbols)
        fpt_valid = next(p for p in all_profiles if p.symbol == "FPT")
        # Omit VRE (seed-driven 30-ticker fallback) and corrupt live FPT (no-masking gate)
        bad_fpt = CompanyProfile(
            symbol="FPT",
            name_vi=None,
            name_en=None,
            exchange_code="HOSE",
            icb_industry_code=None,
            icb_industry_name="Technology",
            source="fixture",
            extracted_at=as_of,
        )
        initial_profiles = [p for p in all_profiles if p.symbol not in {"FPT", "VRE"}] + [bad_fpt]
        loader.load_current(
            "profile",
            _lake_rows_with_idx(initial_profiles),
            run_id="r1",
            run_type="daily",
        )

        dbt_vars = {
            "history_start_date": "2026-12-01",
            "warmup_start_date": "2026-11-20",
            "max_fx_staleness_days": 5,
            "data_source_mode": "fixture",
        }
        run_dbt("seed", vars_dict=dbt_vars)

        with pytest.raises(DbtRunnerError):
            run_dbt("build", select="+snp_company_profiles", vars_dict=dbt_vars)

        with psycopg.connect(dsn) as conn:
            snp_exists = conn.execute(
                "SELECT to_regclass('snapshots.snp_company_profiles')"
            ).fetchone()
            assert snp_exists is not None and snp_exists[0] is None

        # Restore valid FPT while leaving VRE absent from live Bronze profiles
        loader.load_current(
            "profile",
            _lake_rows_with_idx([fpt_valid]),
            run_id="r1-fix",
            run_type="daily",
        )

        run_dbt("build", select="+tag:silver", vars_dict=dbt_vars)

        with psycopg.connect(dsn) as conn:
            stg_cnt = conn.execute(
                "SELECT count(*) FROM silver_stg.stg_company_profiles"
            ).fetchone()
            assert stg_cnt == (30,)
            vre_state = conn.execute(
                "SELECT has_live_profile, _source "
                "FROM silver_stg.stg_company_profiles WHERE symbol = 'VRE'"
            ).fetchone()
            assert vre_state == (False, "seed")
            fpt_state = conn.execute(
                "SELECT has_live_profile, _source "
                "FROM silver_stg.stg_company_profiles WHERE symbol = 'FPT'"
            ).fetchone()
            assert fpt_state == (True, "fixture")

        v2_time = dt.datetime(2026, 12, 5, 18, 0, tzinfo=TZ_ICT)
        fpt_v2 = CompanyProfile(
            symbol="FPT",
            name_vi="Cong ty Co phan FPT",
            name_en="FPT Joint Stock Company",
            exchange_code="HOSE",
            icb_industry_code="9530",
            icb_industry_name="Software and Computer Services",
            source="fixture",
            extracted_at=v2_time,
        )
        loader.load_current(
            "profile",
            _lake_rows_with_idx([fpt_v2]),
            run_id="r2",
            run_type="daily",
        )
        run_dbt("build", select="+tag:silver", vars_dict=dbt_vars)

        with psycopg.connect(dsn) as conn:
            versions = conn.execute(
                """
                SELECT icb_industry_name, observed_from_date, observed_to_date,
                       is_backdated, is_current
                FROM silver_int.int_company_versions
                WHERE symbol = 'FPT'
                ORDER BY observed_from_date
                """
            ).fetchall()
            assert len(versions) == 2
            assert versions[0] == (
                "Technology",
                dt.date(1900, 1, 1),
                dt.date(2026, 12, 4),
                True,
                False,
            )
            assert versions[1] == (
                "Software and Computer Services",
                dt.date(2026, 12, 5),
                dt.date(9999, 12, 31),
                False,
                True,
            )

            max_stg_fx = conn.execute(
                "SELECT max(rate_date) FROM silver_stg.stg_fx_rates"
            ).fetchone()
            assert max_stg_fx is not None and max_stg_fx[0] == dt.date(2026, 12, 3)

            dec4_fx = conn.execute(
                """
                SELECT usd_vnd_rate, is_forward_filled, fx_source_date, fx_staleness_days
                FROM silver_int.int_fx_rates_daily_filled
                WHERE rate_date = DATE '2026-12-04'
                """
            ).fetchone()
            assert dec4_fx is not None
            assert dec4_fx[0] is not None
            assert dec4_fx[1] is True
            assert dec4_fx[2] == dt.date(2026, 12, 3)
            assert dec4_fx[3] == 1
    finally:
        _reset_dw_schemas(dsn)
