{{ config(materialized='table') }}

select
    dt.date_key,
    fx.rate_date,
    fx.usd_vnd_rate,
    fx.eur_vnd_rate,
    fx.usd_jpy_rate,
    fx.jpy_vnd_rate,
    fx.is_forward_filled,
    fx.fx_source_date,
    fx.fx_staleness_days
from {{ ref('int_fx_rates_daily_filled') }} as fx
inner join {{ ref('dim_dates') }} as dt
    on fx.rate_date = dt.calendar_date
where fx.rate_date >= date '{{ var("history_start_date") }}'
