# vn-stock-etl-pipeline

[![CI](https://github.com/DangTitus2801/vn-stock-etl-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DangTitus2801/vn-stock-etl-pipeline/actions/workflows/ci.yml)

Production-grade end-to-end Data Engineering platform extracting **3 years** of daily **VN30 equity OHLCV** bars, the **VNINDEX** market benchmark, **corporate reference metadata (SCD Type 2)**, and **FX rates (`USD/VND`, `EUR/VND`, `JPY/VND`)** into a replayable S3 Parquet lake, idempotent Bronze tables, dbt Medallion layers with Write-Audit-Publish (WAP) quality gates, and a read-only Metabase BI serving layer.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Keyless Public APIs (Verified HTTP 200)"]
        DNSE["DNSE Entrade API (VN30 & VNINDEX OHLCV)"]
        YFX["Yahoo Finance v8 API (USD/VND, EUR/VND, USD/JPY)"]
        SIMP["Simplize API + Seed (VN30 Corporate Profiles)"]
    end

    subgraph Orchestration["Apache Airflow 3.4 (LocalExecutor, :ro Mounts)"]
        DAG["vn_stock_pipeline (Mon-Fri 18:00 ICT | mode=daily|backfill)"]
    end

    subgraph Lake["SeaweedFS S3 (Append-Only Parquet Lake)"]
        PARQ["s3://vn-market-lake/raw/{dataset}/run_type=.../ingestion_date=.../run_id=.../attempt=.../part-*.parquet"]
    end

    subgraph DW["PostgreSQL 16 (vn_market_dw)"]
        BRZ["bronze_raw (4 dlt merge tables + price_revision_log)"]
        STG["silver_stg (Gate 1: Dedup, Typed NUMERIC, Live Guard)"]
        SNP["snapshots (Observed-History SCD2 snp_company_profiles)"]
        INT["silver_int (Gate 2: Calendar Spine, Backdated SCD2, 5d FX LOCF)"]
        GLD_S["gold_staging (Gate 3: 450d Lookback Incremental + dbt Unit Tests)"]
        GLD_M["gold_marts (Atomic Schema-Checked Swap + VACUUM ANALYZE)"]
    end

    subgraph BI["Analytics"]
        MB["Metabase v0.65.8 (bi_reader read-only role)"]
    end

    Sources --> DAG
    DAG -->|"IfNoneMatch + SHA-256"| PARQ
    PARQ -->|"dlt merge / revision reload"| BRZ
    BRZ --> STG -->|"Gate 1 pass"| SNP --> INT
    STG --> INT -->|"Gate 2 pass"| GLD_S -->|"Gate 3 pass + SchemaCheck"| GLD_M --> MB
```

## Key Engineering Highlights

- **Exact Financial Precision:** Zero IEEE 754 `float` in financial domain models or warehouse schemas — strict `Decimal` (`Decimal128` Parquet) in Python and `NUMERIC(p, s)` in PostgreSQL.
- **Timezone & Unit Hygiene:** Upstream DNSE prices (reported in thousand VND) are normalized to full VND via explicit unit multipliers; bar timestamps convert via `Asia/Ho_Chi_Minh` so early-morning ICT opens never shift dates under UTC servers.
- **Closed FX Bar & Bounded Forward-Fill:** `stg_fx_rates` filters bars with `rate_date < (_extracted_at AT TIME ZONE 'Europe/London')::date` so intraday FX quotes at `18:00 ICT` never leak into analytical facts; `int_fx_rates_daily_filled` forward-fills up to `max_fx_staleness_days = 5` and never back-fills prior to the earliest observation.
- **Automated Split / Dividend Revision Reloads:** Overlapping 14-day daily extracts compare incoming closes against `bronze_raw.raw_equity_ohlcv`; any divergence exceeding both `0.2%` and `20 VND` logs to `bronze_raw.price_revision_log`, writes an immutable `revision_reload` Parquet batch covering the ticker's entire stored history, reloads the ticker atomically, and passes `FULL_REFRESH_SYMBOLS_JSON` to `fct_daily_stock_metrics`.
- **Self-Healing Gold:** Every incremental build compares `fct_daily_stock_metrics` with the sources it was built from and recomputes any ticker that is stale or incomplete, so a run that fails after loading Bronze repairs itself on the next one. `assert_gold_matches_sources` blocks the publish otherwise.
- **Point-in-Time VN30 Universe:** All 36 tickers that have been VN30 members since `2023-12-01` are loaded, and `is_vn30_member_on_date` plus the sector mart follow the 30-stock basket of each date.
- **Incremental Invariance (450-Day Lookback):** Incremental runs slice `[recompute_from_date - 450 days]` in `scoped_input` so `SMA-200`, `20d Volatility`, and `52-week High/Low` use full historical context before filtering emitted rows cleanly in `in_scope`.
- **Three-Gate WAP & Schema Drift Guard:** `publish_gold()` validates `gold_staging` vs `gold_marts` column signatures via `pg_attribute` `format_type()` inside a single transaction, rolling back all tables on `SchemaDriftError`, granting `SELECT` to `bi_reader`, and executing `VACUUM (ANALYZE)` post-commit.
- **Zero Repo Pollution:** Docker mounts source, DAGs, fixtures, and `dbt_vn_stock` strictly read-only (`:ro`). `dbt_runner.py` isolates execution in temporary directories so no `dbt_packages/`, `target/`, `logs/`, or `__pycache__/` ever enters the repository.

## Star Schema (`gold_marts`)

| Table | Type | Grain | Key Columns |
|---|---|---|---|
| `dim_dates` | Dimension | 1 row per calendar day | `date_key`, `calendar_date`, `calendar_year`, `is_trading_day`, `session_seq` |
| `dim_companies` | Dimension (SCD2) | 1 row per `(symbol, observed_from_date)` | `company_sk`, `symbol`, `company_name_en`, `icb_industry_name`, `observed_from_date`, `observed_to_date`, `is_backdated`, `is_current` |
| `fct_fx_rates_daily` | Fact | 1 row per reporting calendar day | `date_key`, `rate_date`, `usd_vnd_rate`, `eur_vnd_rate`, `usd_jpy_rate`, `jpy_vnd_rate`, `is_forward_filled`, `fx_staleness_days` |
| `fct_daily_index_benchmarks` | Fact | 1 row per `(index_code, trading_date)` | `index_date_sk`, `date_key`, `close_points`, `gap_sessions`, `daily_return_pct`, `sma_20_points`, `sma_50_points`, `sma_200_points`, `high_52w_points`, `low_52w_points`, `drawdown_52w_pct` |
| `fct_daily_stock_metrics` | Incremental Fact | 1 row per `(symbol, trading_date)` | `stock_date_sk`, `company_sk`, `date_key`, `previous_observation_date`, `close_adj_vnd`, `close_adj_usd`, `daily_return_pct`, `gap_sessions`, `is_flat_candle`, `is_vn30_member_on_date`, `sma_20/50/200_vnd`, `volatility_20d_pct`, `high_52w_vnd`, `low_52w_vnd`, `drawdown_52w_pct`, `volume_ratio_20d`, `turnover_proxy_vnd`, `turnover_proxy_usd`, `benchmark_return_pct`, `excess_return_vs_vnindex_pct` |
| `fct_sector_daily_summary` | Fact | 1 row per `(trading_date, icb_industry_name)` | `sector_date_sk`, `date_key`, `listed_tickers`, `active_tickers`, `halted_tickers`, `avg_daily_return_pct`, `avg_excess_return_vs_vnindex_pct`, `total_turnover_proxy_usd` |

## Verified Live Execution Summary

Verified end-to-end by running the 11-task DAG in Airflow against live public APIs (`DATA_SOURCE_MODE=live`, daily and backfill mode, reporting horizon `2023-12-01` .. `2026-12-21` with 450-day warm-up from `2022-09-07`):

- **`gold_marts.fct_daily_stock_metrics`:** `26,488` rows across `36` tickers and `759` sessions with exactly `30` VN30 members in each, `0` duplicate keys (enforced via unique `(symbol, trading_date)` index), `0` fixture rows. `sma_200_vnd` is only null for the first `199` sessions of the two tickers listed in 2025 (`VPL`, `TCX`).
- **`gold_marts.fct_daily_index_benchmarks`:** `758` VNINDEX sessions (`2024-08-12` is missing upstream).
- **`gold_marts.fct_fx_rates_daily`:** `1,117` daily FX records (`2023-12-01` .. `2026-12-21`).
- **`gold_marts.dim_dates`:** `1,147` rows (`2023-12-01` .. `2027-01-20`, including 30-day future calendar horizon); **`gold_marts.dim_companies`:** `36` rows; **`gold_marts.fct_sector_daily_summary`:** `6,831` rows (`9` sectors per session).
- **Container Memory Budget (`docker stats`):** Core stack peaks at `~1.58 GiB` RSS (limit `3.0 GiB`); full stack with Metabase peaks at `~3.01 GiB` RSS (limit `4.5 GiB`).

## Quickstart

### 1. Prerequisites & Environment

- Python `3.12`, [`uv`](https://docs.astral.sh/uv/), and Docker / Docker Compose.
- Copy `.env.example` to `.env` and populate passwords/credentials. Docker Compose, the CLI and dbt all read this one file; `PG_DSN` is optional.

```bash
uv sync --locked --dev --extra dbt
```

### 2. Run Quality Gates & Offline Tests

```bash
uv run poe check
```

This executes `ruff check`, `ruff format --check`, `mypy --strict src`, `sqlfluff lint dbt_vn_stock`, and unit tests (`--cov-fail-under=85`).

### 3. Run the Full Stack (Airflow 3 + PostgreSQL + SeaweedFS + Metabase)

```bash
docker compose --profile bi up -d --build
```

- Airflow UI: `http://127.0.0.1:8080` (user `admin`; the password is generated on first start, see below)
- Metabase UI: `http://127.0.0.1:3000` (provisioned via read-only `bi_reader` against `gold_marts`)

Read the generated Airflow password:

```bash
docker compose exec airflow-apiserver \
  cat /opt/airflow/logs/simple_auth_manager_passwords.json
```

Auto-provision the Metabase `VN30 Market Overview` dashboard (5 cards from [`docs/metabase_dashboard_queries.sql`](docs/metabase_dashboard_queries.sql)) idempotently after `gold_marts` is populated:

```bash
uv run poe bi-bootstrap
```

Trigger a full historical backfill in Airflow CLI:

```bash
docker compose exec airflow-scheduler \
  airflow dags unpause vn_stock_pipeline

docker compose exec airflow-scheduler \
  airflow dags trigger vn_stock_pipeline \
  --conf '{"mode":"backfill","start_date":"2022-09-07","chunk_months":12}'
```

### 4. CLI Disaster Recovery & Gold Rebuilds

```bash
# Recompute Gold staging and republish gold_marts from existing Silver/Bronze
# Defaults to --full-refresh; pass --no-full-refresh for an incremental rebuild
uv run python -m vn_stock_etl.cli rebuild-gold

# Wipe recovery: replay Bronze, the price revision log, SCD2 history and Gold from the Parquet lake
# (bronze_raw.pipeline_runs is an operational log and starts empty)
uv run python -m vn_stock_etl.cli rebuild-from-lake
```

## CI & Integration Testing

> [!WARNING]
> `uv run poe test-int` and `scripts/ci/assert_gold_stability.py` drop every pipeline schema and delete the raw lake of their target. They always redirect to the `vn_market_dw_test` database and the `vn-market-lake-test` bucket on the configured servers, and refuse to run against anything else. Postgres volumes created before that database existed need it [added once](docs/runbook_gate_failure.md#test-database-missing).

See [`.github/workflows/ci.yml`](.github/workflows/ci.yml):
- **`quality`:** `uv run poe check` + LF line ending and hygiene checks.
- **`integration`:** Runs [`uv run poe test-int`](tests/integration/) (Bronze dedup, Gate 1 snapshot blocking, SCD2 observed history, WAP schema drift rollback, `bi_reader` least-privilege grants, SeaweedFS `IfNoneMatch` + SHA-256, lineage trace, price-revision self-healing, `rebuild-gold`, `rebuild-from-lake`) and [`scripts/ci/assert_gold_stability.py`](scripts/ci/assert_gold_stability.py) against live PostgreSQL 16 + SeaweedFS 4.56.
- **`dags`:** Validates `vn_stock_pipeline` (`DagBag`, task graph, `dw_write` pools, timezone target-date resolution) inside the built Airflow 3.4.0 container.

## Analytical Limitations & Design Scope

- **VN30 Membership Is Maintained by Hand:** Membership intervals (`dbt_vn_stock/seeds/vn30_membership.csv`) come from [press reports of HOSE announcements](docs/source_contracts.md#5-manually-maintained-reference-data), because no keyless API publishes them with effective dates. A future basket change needs a [seed update](docs/runbook_gate_failure.md#vn30-basket-change).
- **Missing `VNINDEX` Bars:** The upstream index feed skips an occasional session (`2024-08-12`). Such a date stays a trading session, but benchmark and excess returns are `NULL` for it and for the session after it.
- **Observed-History SCD2:** Company metadata tracks changes observed from daily snapshots onward (`observed_from_date = 1900-01-01` for initial snapshots), not retrospective corporate registry filings.
- **Turnover Proxy (`turnover_proxy_vnd` / `turnover_proxy_usd`):** Calculated as `close_adj_vnd * volume`. Because upstream split adjustments scale historical prices downward while leaving raw traded share counts intact, pre-split turnover understates historical nominal traded value.
- **Excess Return vs VNINDEX (`excess_return_vs_vnindex_pct`):** Computed as raw `daily_return_pct - benchmark_return_pct` using price-only `VNINDEX` vs dividend-adjusted equities; this metric is neither risk-adjusted nor total-return adjusted.
- **Day-T FX & JPY Triangulation:** At `18:00 ICT`, same-day `Europe/London` FX bars are still open and excluded until the next run (`T+1`), so `close_adj_usd` temporarily uses `T-1` FX (`fx_is_forward_filled = TRUE`) before automatically updating on `T+1`. `jpy_vnd_rate` is derived as `USD/VND / USD/JPY` (~`0.3%` spread vs spot JPY/VND quotes).
- **Price Revision Threshold & Synthetic Test Scenario:** `PriceRevisionDetector` triggers automated full-ticker reloads only for equities diverging by `> 0.2%` relative and `> 20 VND` absolute close difference; small cash dividends under `0.2%` and historical benchmark/FX revisions older than 14 days require manual `mode=backfill`. The `synthetic_price_revision_3pct` fixture scenario is strictly a CI test harness trigger.
- **Public API Usage & Disclaimer:** Data adapters call unauthenticated public market endpoints (`DNSE`, `Yahoo Finance`, `Simplize`) purely for educational / portfolio engineering purposes with exponential backoff (`tenacity`); production commercial deployments should substitute licensed market data feeds obeying vendor Terms of Service.

## Further Documentation

- [Domain Glossary](GLOSSARY.md)
- [Engineering Constraints](CONSTRAINTS.md)
- [Public API Source Contracts](docs/source_contracts.md)
- [Architecture Decision Records](docs/adr/)
- [Gate Failure & Recovery Runbook](docs/runbook_gate_failure.md)
- [End-to-End Lineage Query](docs/lineage_query.sql) & [Metabase BI Queries](docs/metabase_dashboard_queries.sql)
