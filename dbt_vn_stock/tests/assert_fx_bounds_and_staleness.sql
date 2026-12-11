{{ config(tags=['gold']) }}

{% set max_staleness = var('max_fx_staleness_days', 5) %}

select
    rate_date,
    usd_vnd_rate,
    eur_vnd_rate,
    jpy_vnd_rate,
    fx_staleness_days
from {{ ref('fct_fx_rates_daily') }}
where
    (usd_vnd_rate is not null and (usd_vnd_rate < 15000 or usd_vnd_rate > 40000))
    or (eur_vnd_rate is not null and (eur_vnd_rate < 15000 or eur_vnd_rate > 50000))
    or (jpy_vnd_rate is not null and (jpy_vnd_rate < 50 or jpy_vnd_rate > 400))
    or (fx_staleness_days is not null and fx_staleness_days > {{ max_staleness }})
