{# Lower bound of the rows an incremental fct_daily_stock_metrics run always recomputes. #}
{% macro recompute_from_expr(gold) -%}
  {%- set recompute_from = var('recompute_from_date', '') -%}
  {%- if recompute_from | length > 0 -%}
    date '{{ recompute_from }}'
  {%- else -%}
    coalesce(
      (
        select max(prev.trading_date) - {{ var('recompute_fallback_days', 14) }}
        from {{ gold }} as prev
      ),
      date '{{ var("history_start_date") }}'
    )
  {%- endif -%}
{%- endmacro %}

{# Rows on which Gold disagrees with the sources it was built from: changed, missing or orphaned. #}
{% macro stock_metrics_drift(gold) -%}
  select
    coalesce(gold.symbol, src.symbol) as symbol,
    coalesce(gold.trading_date, src.trading_date) as trading_date,
    (src.symbol is null) as is_orphan
  from {{ gold }} as gold
  full outer join {{ ref('stock_metric_inputs') }} as src
    on gold.symbol = src.symbol
    and gold.trading_date = src.trading_date
  where
    gold.symbol is null
    or src.symbol is null
    {%- for col in [
        'company_sk',
        'open_adj_vnd',
        'high_adj_vnd',
        'low_adj_vnd',
        'close_adj_vnd',
        'volume',
        'previous_observation_date',
        'prev_close_vnd',
        'gap_sessions',
        'usd_vnd_rate',
        'fx_is_forward_filled',
        'is_vn30_member_on_date',
        'benchmark_return_pct',
    ] %}
    or gold.{{ col }} is distinct from src.{{ col }}
    {%- endfor %}
{%- endmacro %}

{#
  Pre-hook of fct_daily_stock_metrics. Drops every symbol whose Gold rows can no longer be trusted:
  the ones passed in full_refresh_symbols, plus any that drifted before the recompute window, for
  example because an earlier run loaded a price revision into Bronze and then failed. The model
  recomputes the full history of whatever is missing.
#}
{% macro delete_stale_symbols() -%}
  {%- if is_incremental() -%}
    delete from {{ this }}
    where
      symbol in (
        select drift.symbol
        from ({{ stock_metrics_drift(this) }}) as drift
        where drift.is_orphan or drift.trading_date < {{ recompute_from_expr(this) }}
      )
      {%- for sym in var('full_refresh_symbols', []) %}
      or symbol = '{{ sym | replace("'", "") | trim | upper }}'
      {%- endfor %}
  {%- else -%}
    select 1
  {%- endif -%}
{%- endmacro %}
