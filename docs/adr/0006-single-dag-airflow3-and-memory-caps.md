# 0006. Single Airflow 3 DAG Topology & Host Memory Caps

Date: 2026-12-04
Status: Accepted

## Context

Running Apache Airflow 3 alongside PostgreSQL 16, SeaweedFS, and Metabase locally on a `15-16 GiB` host workstation can exceed available RAM if triggerer/extra API workers run unconstrained, if Metabase JVM heap is uncapped, or if concurrent backfill and daily DAG runs contend on DuckDB/Postgres DDL locks. Additionally, mounting source code read-write into containers pollutes the host Git worktree with `__pycache__`, `dbt_packages/`, `dbt/target/`, and logs.

## Decision

1. **Single Parameterized Airflow 3 DAG (`vn_stock_pipeline`):**
   - Replaces dual-DAG maintenance with one 11-task DAG (`mode = daily | backfill`, `CronTriggerTimetable("0 18 * * 1-5", timezone="Asia/Ho_Chi_Minh")`, `max_active_runs = 1`, `catchup = False`).
   - Tasks 6–11 (`load_bronze` through `publish_gold_marts`) share the single-slot `dw_write` Airflow pool (`slots=1`) to serialize warehouse mutations, while lightweight calendar/API checks sit outside the lock.
   - `resolve_ict_date` explicitly prioritizes `logical_date or data_interval_end` converted to `Asia/Ho_Chi_Minh` to prevent UTC midnight off-by-one drift on manual triggers and cron runs alike.
2. **Read-Only Mounts & Memory Governance (`docker-compose.yml` + `dbt_runner.py`):**
   - Bind mounts `./src`, `./dbt_vn_stock`, `./airflow/dags`, and `./tests/fixtures` are mounted `:ro` inside Airflow containers.
   - `dbt_runner.py` copies `dbt_vn_stock` into an ephemeral `/tmp/dbt_work_*` directory, links pre-built `/opt/dbt_packages` (`DBT_PACKAGES_DIR`), redirects dbt stdout cleanly to stderr so Airflow BashOperator XCom JSON stays uncorrupted, and writes `target/` and `logs/` strictly inside `/tmp`.
   - Hard `mem_limit` caps keep the core stack under `3.0 GiB` RSS (verified `~1.58 GiB` peak during 3-year backfill) and full stack + Metabase (`JAVA_OPTS="-Xms256m -Xmx1g"`) under `4.5 GiB` (verified `~3.01 GiB` peak).

## Considered Options

- **Separate Daily and Backfill DAGs:** Rejected because schema tests, revision detection, and WAP gating logic duplicate across two files and drift over time.
- **Native PythonOperator in-process execution inside Airflow:** Rejected in favor of isolated `BashOperator` invocations with structured single-line JSON stdout (`_emit_json`), cleanly decoupling Airflow dependencies from ETL/dbt virtual environments (`/opt/venvs/etl` and `/opt/venvs/dbt`).

## Consequences

- Repository stays `100%` free of container build/runtime artifacts (`git status --ignored --short` clean).
- Full 3-year backfill + daily incremental + Metabase BI runs stably on developer laptops alongside an IDE and browser.
