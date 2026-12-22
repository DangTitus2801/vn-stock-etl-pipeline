# 0004. Incremental 450-Day Lookback & Price Revision Reloads

Date: 2026-12-04
Status: Accepted

## Context

Two subtle financial correctness hazards break naive incremental equity fact pipelines:

1. **Truncated rolling windows:** Filtering source inputs strictly to `>= recompute_from_date` before computing `SMA-200`, `20d Volatility`, and `52-week High/Low` produces `NULL` or distorted window values for newly ingested rows. Conversely, recomputing rolling windows from scratch on a growing slice and omitting an outer filter overwrites prior historical rows with truncated calculations.
2. **Retroactive split/dividend price adjustments:** Upstream market providers restate entire historical OHLC curves when corporate actions (stock splits, bonus shares, dividends) settle. On HOSE (`+/-7%` daily price limit), fetching only the trailing window fails to propagate historical restatements backwards to prior years unless detected and reloaded.

## Decision

We solve both hazards cleanly using a dual-cutoff incremental strategy combined with automated revision detection:

1. **450-Calendar-Day Warm-up & 3-Step CTE (`fct_daily_stock_metrics`):**
   - Historical backfill ingests `450` calendar days prior to `HISTORY_START_DATE` (`2022-09-07` for `2023-12-01` start, yielding ~300+ HOSE sessions so `SMA-200` and `52-week High/Low` are populated from day one of reporting).
   - Incremental runs read `max(date 'recompute_from_date' - interval '450 days', warmup_start_date)` in `scoped_input`, compute all rolling `LAG` and `AVG`/`MAX`/`MIN`/`STDDEV_SAMP` windows in `windowed` (requiring a full `COUNT(*) = 20` observations for `volatility_20d_pct` as well as `sma_20_vnd`), and **only then** restrict emitted target rows in `in_scope` to `trading_date >= history_start_date` and (`trading_date >= recompute_from_date` OR the symbol has rows missing from Gold).
   - When `recompute_from_date` is omitted during an incremental build, `fct_daily_stock_metrics` falls back to `coalesce(max(trading_date) - var('recompute_fallback_days', 14), history_start_date)` from `{{ this }}` so incremental runs stay bounded to the trailing 14-day window rather than recomputing the entire history.
   - `fct_daily_stock_metrics` declares a unique index on `(symbol, trading_date)` in `gold_staging`, which `publish_gold()` copies atomically into `gold_marts` via `CREATE TABLE IF NOT EXISTS ... (LIKE ... INCLUDING ALL)`.
2. **Automated Revision Detection (`PriceRevisionDetector`) + `pre_hook`:**
   - Daily extracts pull an overlapping 14-day lookback window and compare new close prices against `bronze_raw.raw_equity_ohlcv`.
   - Any symbol exhibiting both `> 0.2%` relative and `> 20 VND` absolute close divergence triggers an immutable `revision_reload` Parquet write that spans `warmup_start_date` through `target_date` plus every session Bronze already holds, an atomic delete+insert reload for that symbol in `bronze_raw.raw_equity_ohlcv`, an audit row in `bronze_raw.price_revision_log`, and propagation via `FULL_REFRESH_SYMBOLS_JSON`.
   - `reload_symbols()` raises `ReloadCoverageError` before deleting anything when the replacement would drop stored sessions, so rerunning an old `target_date` cannot erase newer data.
3. **State-Based Gold Reconciliation (`stock_metric_inputs` + `delete_stale_symbols()`):**
   - `stock_metric_inputs` is a staging-only table that lists every row `fct_daily_stock_metrics` must hold, with the source values that fact copies.
   - The pre-hook deletes each symbol passed in `full_refresh_symbols` and each symbol whose Gold rows before `recompute_from_date` disagree with that table. The model then recomputes the full history of every symbol with missing rows.
   - Gold therefore converges on Bronze even when the run that loaded a revision failed before Gold, because the next run compares data instead of relying on the earlier run's signal. `assert_gold_matches_sources` blocks the publish if any row still disagrees.

## Considered Options

- **Full-table Gold rebuild every night:** Clean, but scales linearly with history length and prevents incremental invariance guarantees during daily runs. Fixed incremental 450-day lookback keeps daily runs O(1) while remaining bit-identical (`assert_gold_stability.py`).
- **370-calendar-day lookback:** Rejected because 370 calendar days contain ~248 HOSE sessions (`< 252` sessions needed for a full 52-week high/low).

## Consequences

- Daily incremental runs never alter frozen pre-recompute indicators for unrevised tickers.
- Revised tickers are refreshed cleanly end-to-end with a full audit log in `bronze_raw.price_revision_log`.

## Self-Healing Scope Matrix

| Anomaly Type | Detection Mechanism | Automated Scope |
|---|---|---|
| Equity split / bonus / dividend > 0.2% & > 20 VND | Overlapping 14-day `PriceRevisionDetector` | Parquet + Bronze + Gold reload of the symbol's entire stored history |
| Gold left stale by a run that failed after loading Bronze | `delete_stale_symbols()` compares Gold with `stock_metric_inputs` | Full Gold recompute of the affected symbols on the next run |
| Ticker added to the tracked universe | No stored equity rows for the symbol | Full history from `warmup_start_date` on the next daily run |
| `VNINDEX` session missing upstream | At least half of the tracked tickers traded | Date stays a trading session; benchmark and excess returns are `NULL` |
| Intraday unclosed FX bar at 18:00 ICT | London-date filter in `stg_fx_rates` + `T+1` overlap | Uses `T-1` closed FX on day `T`, self-heals to actual day-`T` FX on day `T+1` |
| Small cash dividend (< 0.2%) or > 14-day index/FX restatement | Out of automated detector window | Resolved via manual `mode=backfill` run |
