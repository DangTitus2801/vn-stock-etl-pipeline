{{ config(tags=['gold']) }}

{% set max_staleness = var('max_fx_staleness_days', 5) %}

select
    fx.rate_date,
    fx.usd_vnd_rate,
    fx.eur_vnd_rate,
    fx.jpy_vnd_rate,
    fx.fx_staleness_days
from {{ ref('fct_fx_rates_daily') }} as fx
inner join {{ ref('dim_dates') }} as dt
    on fx.date_key = dt.date_key
where
    (fx.usd_vnd_rate is not null and (fx.usd_vnd_rate < 18000 or fx.usd_vnd_rate > 35000))
    or (fx.eur_vnd_rate is not null and (fx.eur_vnd_rate < 20000 or fx.eur_vnd_rate > 42000))
    or (fx.jpy_vnd_rate is not null and (fx.jpy_vnd_rate < 100 or fx.jpy_vnd_rate > 300))
    or (fx.fx_staleness_days is not null and fx.fx_staleness_days > {{ max_staleness }})
    or (
        dt.is_trading_day
        and (fx.usd_vnd_rate is null or fx.eur_vnd_rate is null or fx.jpy_vnd_rate is null)
    )
