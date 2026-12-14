# 0003. Medallion Write-Audit-Publish & Schema Drift Guard

Date: 2026-12-04
Status: Accepted

## Context

Data consumers (Metabase dashboards connecting via the least-privilege `bi_reader` role) must never see half-transformed tables, failed dbt runs, silent numeric-type regressions, or unverified market rows. PostgreSQL does not support cross-schema atomic `ALTER TABLE ... SWAP`, and direct dbt incremental writes to serving tables expose BI users to transient intermediate failures or partial publishes.

## Decision

We enforce a three-gate **Write-Audit-Publish (WAP)** lifecycle across isolated PostgreSQL schemas inside `vn_market_dw`:

1. **Gate 1 (`silver_stg`):** Views standardize column names and cast exact `NUMERIC(p, s)` precision (`open_adj_vnd`, `close_adj_vnd`, `rate`). `dbt build --select +tag:silver` tests unique primary keys, OHLC inequalities, positive volume, and blocks fixture contamination (`assert_no_fixture_rows_in_live`) **before** `snapshots.snp_company_profiles` executes.
2. **Gate 2 (`silver_int`):** Materialized intermediates construct the VNINDEX trading-session spine (`int_trading_calendar`), observed-history SCD2 company versions (`int_company_versions`), and staleness-bounded FX forward-fills (`int_fx_rates_daily_filled`) and must pass schema tests before Gold builds begin.
3. **Gate 3 (`gold_staging` -> `gold_marts`):** Gold models materialize into `gold_staging`. `dbt run --select tag:gold` is followed by `dbt test --select tag:gold` (schema, singular, and native dbt unit tests). Only after Gate 3 passes does `publish_gold()` open a single transaction in PostgreSQL, ensure target tables exist (`CREATE TABLE IF NOT EXISTS ... LIKE`), compare column names and exact `pg_catalog.format_type(atttypid, atttypmod)` signatures between `gold_staging` and `gold_marts` (raising `SchemaDriftError` and rolling back completely on any mismatch), `DELETE` + `INSERT` all target tables atomically, grant `SELECT` to `bi_reader`, commit, and execute `VACUUM (ANALYZE)` outside the transaction.

## Considered Options

- **View switching / Blue-Green schema renames:** Rejected because Metabase and downstream SQL queries bind schema-qualified table references and foreign-key relationships in `gold_marts`, and schema renames require short-lived exclusive locks that interfere with active BI sessions.
- **Direct dbt materialization into `gold_marts`:** Rejected because incremental failures, pre-hook partial deletes, or schema changes could leave serving tables inconsistent or leak unverified batches to `bi_reader`.

## Consequences

- `SchemaDriftError` protects `gold_marts` from silent column renames or precision changes (for example, `NUMERIC(18,2)` drifting to `double precision`), rolling back the entire multi-table publish on failure.
- Intentional breaking Gold DDL upgrades require dropping or migrating the affected `gold_marts` table once before re-running `rebuild-gold --full-refresh`.
- `bi_reader` only ever holds `USAGE` + `SELECT` on `gold_marts`, keeping `bronze_raw`, `silver_*`, `snapshots`, and `gold_staging` completely isolated.
