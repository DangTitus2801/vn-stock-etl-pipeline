"""Disposable targets for the suites that wipe a warehouse and a lake.

Every destructive helper refuses to run unless the settings point at the dedicated test
database and bucket, so a suite started next to a live stack can never erase real data.
"""

from __future__ import annotations

from urllib.parse import urlsplit

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import ClientError

from vn_stock_etl.config import PipelineSettings

TEST_DATABASE = "vn_market_dw_test"
TEST_BUCKET = "vn-market-lake-test"
_SCHEMAS = ("bronze_raw", "silver_stg", "snapshots", "silver_int", "gold_staging", "gold_marts")
_CREATE_DB_HINT = f"docker compose exec postgres createdb -U postgres -O etl_writer {TEST_DATABASE}"


class UnsafeTestTargetError(RuntimeError):
    """Raised when a destructive test helper is not aimed at the disposable targets."""


def disposable_env(settings: PipelineSettings) -> dict[str, str]:
    """Return overrides that move a configuration onto the test database and bucket."""
    dsn = urlsplit(settings.pg_dsn.get_secret_value())._replace(path=f"/{TEST_DATABASE}")
    return {"PG_DSN": dsn.geturl(), "S3_BUCKET": TEST_BUCKET}


def assert_disposable(settings: PipelineSettings) -> None:
    """Raise unless both the warehouse and the lake are the dedicated test targets."""
    database = settings.dbt_env["PG_DATABASE"]
    if database != TEST_DATABASE or settings.s3_bucket != TEST_BUCKET:
        raise UnsafeTestTargetError(
            f"Refusing to wipe database {database!r} and bucket {settings.s3_bucket!r}; "
            f"expected {TEST_DATABASE!r} and {TEST_BUCKET!r}"
        )


def reset_warehouse(settings: PipelineSettings) -> None:
    """Drop and recreate every pipeline schema in the test database."""
    assert_disposable(settings)
    try:
        conn = psycopg.connect(settings.pg_dsn.get_secret_value(), autocommit=True)
    except psycopg.OperationalError as exc:
        raise UnsafeTestTargetError(
            f"Cannot open the test database. If it does not exist yet, run: {_CREATE_DB_HINT}"
        ) from exc
    with conn:
        for schema in _SCHEMAS:
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.execute(f"CREATE SCHEMA {schema} AUTHORIZATION etl_writer")
        conn.execute("GRANT USAGE ON SCHEMA gold_marts TO bi_reader")
        conn.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA gold_marts "
            "GRANT SELECT ON TABLES TO bi_reader"
        )


def clear_lake(settings: PipelineSettings) -> None:
    """Delete every raw object from the test bucket."""
    assert_disposable(settings)
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key.get_secret_value(),
        aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=settings.s3_bucket, Prefix="raw/"
        ):
            for obj in page.get("Contents", []):
                s3.delete_object(Bucket=settings.s3_bucket, Key=obj["Key"])
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "NoSuchBucket":
            raise
