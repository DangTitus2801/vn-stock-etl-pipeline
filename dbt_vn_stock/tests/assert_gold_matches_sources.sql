{{ config(tags=['gold']) }}

-- Blocks the publish when any fct_daily_stock_metrics row is stale, missing or orphaned.
{{ stock_metrics_drift(ref('fct_daily_stock_metrics')) }}
