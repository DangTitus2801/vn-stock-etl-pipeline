# Gate Failure & Operational Recovery Runbook

## 1. Quick Diagnostics Checklist

Inspect the failing Airflow task logs or run the CLI locally with verbose stderr logging:

```bash
# Check recent Airflow task states
docker compose exec airflow-scheduler airflow tasks states-for-dag-run vn_stock_pipeline <run_id>

# Inspect lineage or latest load timestamps in PostgreSQL
docker compose exec -T postgres psql -U postgres -d vn_market_dw < docs/lineage_query.sql
```

## 2. Recovery by Failure Gate

### Calendar Gate Failed (`check_calendar` exit code 1: `MISSING_DATA` or `LOW_COVERAGE`)

- **Cause:** Weekday is not in `dbt_vn_stock/seeds/vn_market_holidays.csv` and upstream DNSE/Yahoo returned `< min_equity_coverage` (`32`) symbols (either an unannounced exchange holiday or upstream API downtime prior to close).
- **Resolution:**
  - If today was an official exchange holiday, append the ISO date to `dbt_vn_stock/seeds/vn_market_holidays.csv`, run `cli dbt --cmd seed`, and re-trigger the DAG run. Downstream tasks will skip cleanly with `HOLIDAY`.
  - If upstream API experienced a temporary outage, wait for stability and clear the `check_calendar` task in Airflow to retry. Note: `DATA_SOURCE_MODE=live` intentionally fails fast rather than fabricating synthetic bars.

### Gate 1 Failure (`dbt_source_freshness` / `dbt_seed_and_silver_stg` failed)

- **Behavior:** `dbt_source_freshness` verifies `bronze_raw` `_extracted_at` freshness thresholds (`warn_after: 2d`, `error_after: 4d` in live mode; skipped cleanly in `fixture` mode) before `dbt_seed_and_silver_stg` runs `dbt build --select 'resource_type:seed staging'`. Downstream snapshot (`snp_company_profiles`), intermediates, Gold models, and `gold_marts` were **NOT modified**. `gold_marts` continues serving the previous verified day's data to Metabase.
- **Common Causes & Fixes:**
  1. `assert_no_fixture_rows_in_live`: Synthetic `_source = 'fixture'` rows landed in a live database. Delete offending rows from `bronze_raw.*` or reset schemas cleanly before running `live`.
  2. Duplicate PK or OHLC inequality (`high < close` or `close <= 0`): Query the compiled SQL failing rows directly from `silver_stg.*` and inspect the corresponding immutable Parquet file in SeaweedFS (`raw/{dataset}/...`).

### Gate 2 Failure (`dbt_snapshot_and_silver_int` failed)

- **Behavior:** `silver_stg` passed and `snp_company_profiles` ran, but an invariant in `silver_int` failed (for instance FX rate bounds outside `[15000, 40000]` USD/VND or staleness exceeding `max_fx_staleness_days = 5`).
- **Resolution:** Inspect `silver_int.int_fx_rates_daily_filled` (`fx_staleness_days`, `usd_vnd_rate`) and verify upstream Yahoo Finance FX endpoints (`USDVND=X`, `EURVND=X`, `JPY=X`). Re-run `cli run-window` once FX bars recover.

### Gate 3 Failure (`dbt_gold_build_and_test` failed)

- **Behavior:** `gold_staging` holds the failed build; `gold_marts` remains untouched.
- **Resolution:** Inspect failing dbt test output in task logs (including dbt unit tests in `_unit_tests.yml`, `assert_ohlc_integrity`, and `assert_fx_bounds_and_staleness`). Fix the SQL or upstream bronze row, then recover solely from Silver without re-hitting APIs (`rebuild-gold` defaults to `--full-refresh`; pass `--no-full-refresh` for an incremental rebuild):
  ```bash
  python -m vn_stock_etl.cli rebuild-gold
  ```

### Publish Failure (`publish_gold_marts` raises `SchemaDriftError`)

- **Behavior:** The multi-table transaction in `publish_gold()` rolled back completely; zero partial tables were updated in `gold_marts`.
- **Cause:** A column name or PostgreSQL type (`format_type`) changed in `gold_staging.*` relative to an existing table in `gold_marts.*`.
- **Resolution:** Review the schema diff in the error message. If intentional, drop the stale `gold_marts.<table_name>` target table inside a maintenance window, then run `python -m vn_stock_etl.cli publish`.

### Price Revision / Corporate Action Split Reload

- **Behavior:** When `detect-revisions` observes > `0.2%` relative and > `20 VND` absolute close divergence vs `bronze_raw`, it logs rows to `bronze_raw.price_revision_log`, reloads the ticker's entire stored history in `bronze_raw.raw_equity_ohlcv`, and passes `FULL_REFRESH_SYMBOLS_JSON` to `fct_daily_stock_metrics`.
- **If the run fails before Gold:** Rerun it or wait for the next one. The Gold build finds the symbols that disagree with Bronze and recomputes them.
- **`ReloadCoverageError`:** The API returned less history than Bronze already holds, so nothing was deleted. Retry once the source is complete.
- **Manual Replay:**
  ```bash
  python -m vn_stock_etl.cli rebuild-gold --full-refresh-symbols FPT
  ```

### Full Disaster Recovery from Object Lake (`SeaweedFS`)

If `vn_market_dw` schemas are dropped or corrupted, reconstruct Bronze, the price revision log, SCD2 history, Silver and Gold from the immutable S3 Parquet lake without external API calls. Only `bronze_raw.pipeline_runs`, the operational run log, starts empty:

```bash
python -m vn_stock_etl.cli rebuild-from-lake
```

SCD2 history is replayed only while `snapshots.snp_company_profiles` is missing or empty. Drop that table first if the snapshot itself is corrupted.

## 3. Routine Maintenance

### VN30 Basket Change

HOSE reviews the basket twice a year and can replace a member in between.

1. Add each new ticker with its sector to `dbt_vn_stock/seeds/vn30_constituents.csv` and to `DEFAULT_VN30_SYMBOLS` in `src/vn_stock_etl/config.py`.
2. In `dbt_vn_stock/seeds/vn30_membership.csv`, close the leaving ticker's interval on the last day before the change and open the new one on the effective date.
3. Run the pipeline. The next daily run loads the new ticker's full history, and `assert_vn30_has_30_members` blocks the build if the basket does not have 30 members.

### Test Database Missing

`uv run poe test-int` and `scripts/ci/assert_gold_stability.py` wipe their warehouse and lake, so they only accept `vn_market_dw_test` and the `vn-market-lake-test` bucket. New Postgres volumes contain that database. Create it once on older ones:

```bash
docker compose exec postgres createdb -U postgres -O etl_writer vn_market_dw_test
```
