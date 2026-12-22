"""Append-only Hive-partitioned Parquet lake on SeaweedFS/S3 with SHA-256 integrity."""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import re
from collections.abc import Iterator, Sequence
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, get_args, get_origin

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import BaseModel

from vn_stock_etl.config import PipelineSettings

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

_ATTEMPT_PART_RE = re.compile(r"/attempt=(\d+)/part-(\d+)\.parquet$")
_EXISTING_KEY_CODES = frozenset({"412", "PreconditionFailed", "ConditionalRequestConflict"})
_EXISTING_BUCKET_CODES = frozenset({"BucketAlreadyOwnedByYou", "BucketAlreadyExists"})


class LakeKeyExistsError(Exception):
    """Raised when attempting to overwrite an existing immutable lake object."""


class LakeChecksumError(Exception):
    """Raised when an object's SHA-256 digest does not match S3 user metadata."""


def sanitize_run_id(raw: str) -> str:
    """Normalize an Airflow run_id to [A-Za-z0-9_-] with a collision-free SHA-1 suffix."""
    slug = re.sub(r"[^A-Za-z0-9_-]", "_", raw)
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8]
    return f"{slug}-{digest}"


def _unwrap_optional(ann: Any) -> Any:
    origin = get_origin(ann)
    if origin is None:
        return ann
    args = [a for a in get_args(ann) if a is not type(None)]
    return args[0] if len(args) == 1 else ann


def _arrow_type_for_field(ann: Any, values: Sequence[Any]) -> pa.DataType:
    base = _unwrap_optional(ann)
    if base is Decimal:
        scales = [
            abs(int(v.as_tuple().exponent))
            for v in values
            if isinstance(v, Decimal) and isinstance(v.as_tuple().exponent, int)
        ]
        scale = min(max(scales, default=2), 10)
        return pa.decimal128(18, max(scale, 2))
    if base is int:
        return pa.int64()
    if base is dt.date:
        return pa.date32()
    if base is dt.datetime:
        return pa.timestamp("us", tz="UTC")
    return pa.string()


def _normalize_cell(val: Any, dtype: pa.DataType) -> Any:
    if val is None:
        return None
    if isinstance(val, dt.datetime):
        return val.astimezone(dt.UTC) if val.tzinfo else val.replace(tzinfo=dt.UTC)
    if pa.types.is_decimal(dtype) and isinstance(val, Decimal):
        scale = dtype.scale
        return val.quantize(Decimal(10) ** -scale)
    return val


def _records_to_parquet_bytes(records: Sequence[BaseModel]) -> bytes:
    model_cls = type(records[0])
    dicts = [rec.model_dump() for rec in records]
    fields: list[pa.Field] = []
    columns: dict[str, list[Any]] = {}

    for name, field_info in model_cls.model_fields.items():
        col_vals = [d[name] for d in dicts]
        dtype = _arrow_type_for_field(field_info.annotation, col_vals)
        fields.append(pa.field(name, dtype, nullable=True))
        columns[name] = [_normalize_cell(v, dtype) for v in col_vals]

    table = pa.table(columns, schema=pa.schema(fields))
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


class AppendOnlyParquetLake:
    """Immutable Hive-partitioned Parquet lake backed by S3/SeaweedFS."""

    def __init__(self, *, s3_client: S3Client, bucket: str) -> None:
        self._s3 = s3_client
        self._bucket = bucket

    @classmethod
    def from_settings(cls, settings: PipelineSettings) -> AppendOnlyParquetLake:
        client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.s3_access_key.get_secret_value(),
            aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        return cls(s3_client=client, bucket=settings.s3_bucket)

    def ensure_bucket(self) -> None:
        """Create the lake bucket idempotently if it does not exist."""
        try:
            self._s3.head_bucket(Bucket=self._bucket)
            return
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchBucket"}:
                raise
        try:
            self._s3.create_bucket(Bucket=self._bucket)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in _EXISTING_BUCKET_CODES:
                raise

    def _object_exists(self, key: str) -> bool:
        try:
            self._s3.head_object(Bucket=self._bucket, Key=key)
            return True
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey"}:
                return False
            raise

    def write_batch(
        self,
        dataset: str,
        records: Sequence[BaseModel],
        *,
        run_id: str,
        run_type: Literal["daily", "backfill", "revision_reload"],
        ingestion_date: dt.date,
        attempt: int,
        part: int = 0,
    ) -> str | None:
        """Write a non-empty batch to an immutable Hive partition key with SHA-256."""
        if not records:
            return None
        safe_rid = sanitize_run_id(run_id)
        key = (
            f"raw/{dataset}/run_type={run_type}/ingestion_date={ingestion_date.isoformat()}"
            f"/run_id={safe_rid}/attempt={attempt}/part-{part:03d}.parquet"
        )
        if self._object_exists(key):
            raise LakeKeyExistsError(f"Immutable lake object already exists: {key}")

        payload = _records_to_parquet_bytes(records)
        digest = hashlib.sha256(payload).hexdigest()
        try:
            self._s3.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=payload,
                Metadata={"sha256": digest},
                IfNoneMatch="*",
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = str(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", ""))
            if code in _EXISTING_KEY_CODES or status == "412":
                raise LakeKeyExistsError(f"Immutable lake object already exists: {key}") from exc
            raise
        return key

    def _read_verified_object(self, key: str, part: int) -> list[dict[str, Any]]:
        resp = self._s3.get_object(Bucket=self._bucket, Key=key)
        expected_sha = resp.get("Metadata", {}).get("sha256")
        raw = resp["Body"].read()
        actual_sha = hashlib.sha256(raw).hexdigest()
        if not expected_sha or expected_sha != actual_sha:
            raise LakeChecksumError(
                f"SHA-256 mismatch for {key}: expected={expected_sha!r}, actual={actual_sha!r}"
            )
        rows: list[dict[str, Any]] = pq.read_table(pa.BufferReader(raw)).to_pylist()
        for idx, row in enumerate(rows):
            row["_part"] = part
            row["_row_index"] = idx
        return rows

    def _list_keys(self, prefix: str) -> list[str]:
        paginator = self._s3.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj.get("Key")
                if key:
                    keys.append(key)
        return keys

    def read_run(
        self,
        dataset: str,
        *,
        run_type: str,
        ingestion_date: dt.date,
        run_id: str,
    ) -> list[dict[str, Any]]:
        """Read all parts of the highest attempt for a given run."""
        safe_rid = sanitize_run_id(run_id)
        prefix = (
            f"raw/{dataset}/run_type={run_type}/ingestion_date={ingestion_date.isoformat()}"
            f"/run_id={safe_rid}/"
        )
        matched: list[tuple[int, int, str]] = []
        for key in self._list_keys(prefix):
            m = _ATTEMPT_PART_RE.search(key)
            if m:
                matched.append((int(m.group(1)), int(m.group(2)), key))
        if not matched:
            return []
        max_attempt = max(item[0] for item in matched)
        selected = sorted((part, key) for att, part, key in matched if att == max_attempt)
        out: list[dict[str, Any]] = []
        for part, key in selected:
            out.extend(self._read_verified_object(key, part))
        return out

    def read_dataset_objects(self, dataset: str) -> Iterator[tuple[str, list[dict[str, Any]]]]:
        """Yield every verified object of a dataset as ``(key, rows)`` in key order."""
        for key in sorted(self._list_keys(f"raw/{dataset}/")):
            m = _ATTEMPT_PART_RE.search(key)
            if m:
                yield key, self._read_verified_object(key, int(m.group(2)))

    def read_dataset_history(
        self,
        dataset: str,
        pk_fields: Sequence[str],
    ) -> list[dict[str, Any]]:
        """Read full dataset history sorted deterministically and deduplicated by PK."""
        all_rows: list[dict[str, Any]] = []
        for _key, rows in self.read_dataset_objects(dataset):
            all_rows.extend(rows)

        all_rows.sort(
            key=lambda r: (
                r.get("extracted_at") or dt.datetime.min.replace(tzinfo=dt.UTC),
                int(r["_part"]),
                int(r["_row_index"]),
            )
        )
        deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in all_rows:
            pk = tuple(row[k] for k in pk_fields)
            deduped[pk] = row
        return list(deduped.values())
