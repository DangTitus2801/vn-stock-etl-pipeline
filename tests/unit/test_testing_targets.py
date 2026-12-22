"""Unit tests proving that destructive suites can only wipe the disposable targets."""

from __future__ import annotations

import boto3
import psycopg
import pytest
from moto import mock_aws

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.testing import (
    TEST_BUCKET,
    TEST_DATABASE,
    UnsafeTestTargetError,
    clear_lake,
    disposable_env,
    reset_warehouse,
)

_LIVE_DSN = "postgresql://etl_writer:p%40ss@127.0.0.1:5432/vn_market_dw"


def _settings(monkeypatch: pytest.MonkeyPatch, dsn: str, bucket: str) -> PipelineSettings:
    monkeypatch.setenv("S3_ENDPOINT_URL", "https://s3.amazonaws.com")
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", dsn)
    monkeypatch.setenv("S3_BUCKET", bucket)
    return PipelineSettings(_env_file=None)


def test_disposable_env_swaps_only_database_and_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    live = _settings(monkeypatch, _LIVE_DSN, "vn-market-lake")
    assert disposable_env(live) == {
        "PG_DSN": f"postgresql://etl_writer:p%40ss@127.0.0.1:5432/{TEST_DATABASE}",
        "S3_BUCKET": TEST_BUCKET,
    }


@pytest.mark.parametrize(
    ("dsn", "bucket"),
    [
        (_LIVE_DSN, "vn-market-lake"),
        (_LIVE_DSN, TEST_BUCKET),
        (f"postgresql://u:p@127.0.0.1:5432/{TEST_DATABASE}", "vn-market-lake"),
    ],
)
def test_destructive_helpers_refuse_live_targets(
    monkeypatch: pytest.MonkeyPatch, dsn: str, bucket: str
) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("must not connect")

    monkeypatch.setattr(psycopg, "connect", forbidden)
    monkeypatch.setattr(boto3, "client", forbidden)
    settings = _settings(monkeypatch, dsn, bucket)
    for wipe in (reset_warehouse, clear_lake):
        with pytest.raises(UnsafeTestTargetError, match="Refusing to wipe"):
            wipe(settings)


def test_reset_warehouse_explains_how_to_create_the_test_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unavailable(*_args: object, **_kwargs: object) -> None:
        raise psycopg.OperationalError("database does not exist")

    monkeypatch.setattr(psycopg, "connect", unavailable)
    settings = _settings(monkeypatch, f"postgresql://u:p@localhost/{TEST_DATABASE}", TEST_BUCKET)
    with pytest.raises(UnsafeTestTargetError, match=f"createdb .* {TEST_DATABASE}"):
        reset_warehouse(settings)


@mock_aws
def test_clear_lake_deletes_raw_objects_of_the_test_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _settings(monkeypatch, f"postgresql://u:p@localhost/{TEST_DATABASE}", TEST_BUCKET)
    clear_lake(settings)  # a missing bucket is already clear

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=TEST_BUCKET)
    for key in ("raw/equity/part-000.parquet", "other/keep.txt"):
        s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"x")
    clear_lake(settings)
    remaining = s3.list_objects_v2(Bucket=TEST_BUCKET)["Contents"]
    assert [obj["Key"] for obj in remaining] == ["other/keep.txt"]
