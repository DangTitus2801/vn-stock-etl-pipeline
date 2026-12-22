# 0002. Append-Only Parquet Lake on SeaweedFS

Date: 2026-12-03
Status: Accepted

## Context

The pipeline requires a local S3-compatible object store to decouple raw extraction from PostgreSQL ingestion so the entire Data Warehouse (`bronze_raw`, `silver_*`, `gold_*`) can be rebuilt deterministically from lake storage without re-hitting upstream APIs. MinIO stopped publishing free community Docker images in October 2025, and mutable partition overwrites risk silent data loss or corrupted partial reads across retries.

## Decision

We deploy **SeaweedFS** (`weed server -s3`, path-style S3 API, pinned image tag; **RustFS** designated as fallback Option B if S3 compatibility issues arise in Task 1/7) as an **immutable, append-only Parquet lake** storing `Decimal128`-typed Snappy Parquet files under `raw/{dataset}/run_type={rt}/ingestion_date={d}/run_id={rid}/attempt={n}/part-{k:03d}.parquet`, with a `sha256` digest stored in S3 object user metadata (`x-amz-meta-sha256`) and verified on every read.

## Considered Options

- **Mutable `dt=YYYY-MM-DD/part-*.parquet` overwrites:** Rejected because concurrent retries or chunk overlaps cause non-deterministic file accumulation or mixed Hive partition depths.
- **Direct API → Postgres ingestion without an object lake:** Rejected because upstream APIs revise historical prices and may become unavailable; an immutable lake preserves raw extraction history and enables `rebuild-from-lake`.

## Consequences

- Re-writing an existing object key raises `LakeKeyExistsError` instead of silently overwriting prior attempts; `read_run` automatically selects the highest `attempt` for a run and verifies `sha256` checksums (`LakeChecksumError` on tampering).
- `run_id` values from Airflow (which contain `:` and `+`) must be sanitized cleanly with a deterministic hash suffix (`sanitize_run_id`) before forming S3 keys.
- Full warehouse recovery (`rebuild-from-lake`) sorts all lake objects by `(_extracted_at, _part, _row_index)` and deduplicates globally by primary key so S3 listing order never affects Postgres state.
- The replay restores the four Bronze tables, `price_revision_log` and the SCD2 snapshot, then rebuilds Silver and Gold from them. SCD2 versions come back by running the snapshot once per date on which a Bronze profile first appeared or changed. `bronze_raw.pipeline_runs` is an operational log that never reaches the lake, so earlier run records are not restored.
