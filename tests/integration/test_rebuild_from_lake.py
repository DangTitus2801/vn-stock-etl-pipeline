"""Integration test verifying full disaster recovery from S3 Parquet lake."""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import boto3
import psycopg
import pytest
from botocore.config import Config

from vn_stock_etl import cli
from vn_stock_etl.config import PipelineSettings

pytestmark = pytest.mark.integration


def _configure_env() -> tuple[str, PipelineSettings]:
    pw = os.getenv("ETL_WRITER_PASSWORD", "")
    env_file = Path(".env")
    if env_file.is_file() and not pw:
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("ETL_WRITER_PASSWORD="):
                pw = line.split("=", 1)[1].strip()
    dsn = os.getenv("PG_DSN") or f"postgresql://etl_writer:{pw}@127.0.0.1:5432/vn_market_dw"
    os.environ.setdefault("PG_HOST", "127.0.0.1")
    os.environ.setdefault("PG_PORT", "5432")
    os.environ.setdefault("PG_USER", "etl_writer")
    os.environ["ETL_WRITER_PASSWORD"] = pw
    os.environ.setdefault("PG_DATABASE", "vn_market_dw")
    os.environ["PG_DSN"] = dsn
    os.environ.setdefault("S3_ENDPOINT_URL", "http://127.0.0.1:8333")
    settings = PipelineSettings()
    return dsn, settings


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


def _clear_s3_prefix(settings: PipelineSettings, prefix: str = "raw/") -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key.get_secret_value(),
        aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=settings.s3_bucket, Prefix=prefix):
        objs = [{"Key": obj["Key"]} for obj in page.get("Contents", []) if "Key" in obj]
        if objs:
            s3.delete_objects(Bucket=settings.s3_bucket, Delete={"Objects": objs})


def test_rebuild_from_lake_reconstructs_full_dw_after_schema_wipe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn, settings = _configure_env()
    _reset_dw(dsn)
    monkeypatch.setenv("DATA_SOURCE_MODE", "fixture")
    monkeypatch.setenv("HISTORY_START_DATE", "2024-01-02")

    try:
        _clear_s3_prefix(settings)
        assert (
            cli.main(
                [
                    "run-window",
                    "--run-id",
                    f"rfl-{uuid.uuid4().hex[:8]}",
                    "--mode",
                    "backfill",
                    "--start",
                    "2024-01-02",
                    "--end",
                    "2024-01-22",
                    "--ingestion-date",
                    "2024-01-22",
                    "--as-of",
                    "2024-01-22T18:00:00+07:00",
                ]
            )
            == 0
        )

        with psycopg.connect(dsn) as conn:
            orig_row = conn.execute(
                "SELECT count(*), sum(close_adj_vnd) FROM gold_marts.fct_daily_stock_metrics"
            ).fetchone()
            assert orig_row is not None and orig_row[0] > 0

        # Disaster wipe of entire warehouse
        _reset_dw(dsn)

        # Replay cleanly from SeaweedFS lake only
        assert cli.main(["rebuild-from-lake", "--run-id", f"replay-{uuid.uuid4().hex[:8]}"]) == 0

        with psycopg.connect(dsn) as conn:
            rebuilt_row = conn.execute(
                "SELECT count(*), sum(close_adj_vnd) FROM gold_marts.fct_daily_stock_metrics"
            ).fetchone()
            assert rebuilt_row == orig_row
    finally:
        _reset_dw(dsn)
