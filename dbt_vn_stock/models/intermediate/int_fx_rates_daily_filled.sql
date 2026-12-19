{{ config(materialized='table') }}

{% set max_staleness = var('max_fx_staleness_days', 5) %}

with pivoted as (
    select
        fx.rate_date,
        max(case when fx.base_currency = 'USD' and fx.quote_currency = 'VND' then fx.rate end)
            as usd_vnd_raw,
        max(case when fx.base_currency = 'EUR' and fx.quote_currency = 'VND' then fx.rate end)
            as eur_vnd_raw,
        max(case when fx.base_currency = 'USD' and fx.quote_currency = 'JPY' then fx.rate end)
            as usd_jpy_raw
    from {{ ref('stg_fx_rates') }} as fx
    group by fx.rate_date
),

fx_bounds as (
    select
        greatest(
            (select max(p.rate_date) from pivoted as p),
            (
                select max(c.calendar_date)
                from {{ ref('int_trading_calendar') }} as c
                where c.is_trading_day
            )
        ) as max_fx_date
),

joined as (
    select
        cal.calendar_date as rate_date,
        piv.usd_vnd_raw,
        piv.eur_vnd_raw,
        piv.usd_jpy_raw
    from {{ ref('int_trading_calendar') }} as cal
    cross join fx_bounds as b
    left join pivoted as piv
        on cal.calendar_date = piv.rate_date
    where cal.calendar_date <= b.max_fx_date
),

with_anchors as (
    select
        j.rate_date,
        j.usd_vnd_raw,
        j.eur_vnd_raw,
        j.usd_jpy_raw,
        max(case when j.usd_vnd_raw is not null then j.rate_date end)
            over (order by j.rate_date rows between unbounded preceding and current row)
            as last_usd_vnd_date,
        max(case when j.eur_vnd_raw is not null then j.rate_date end)
            over (order by j.rate_date rows between unbounded preceding and current row)
            as last_eur_vnd_date,
        max(case when j.usd_jpy_raw is not null then j.rate_date end)
            over (order by j.rate_date rows between unbounded preceding and current row)
            as last_usd_jpy_date
    from joined as j
),

filled as (
    select
        wa.rate_date,
        wa.usd_vnd_raw,
        wa.eur_vnd_raw,
        wa.usd_jpy_raw,
        wa.last_usd_vnd_date,
        wa.last_eur_vnd_date,
        wa.last_usd_jpy_date,
        case
            when
                wa.last_usd_vnd_date is not null
                and (wa.rate_date - wa.last_usd_vnd_date) <= {{ max_staleness }}
                then max(wa.usd_vnd_raw) over (partition by wa.last_usd_vnd_date)
        end as usd_vnd_rate,
        case
            when
                wa.last_eur_vnd_date is not null
                and (wa.rate_date - wa.last_eur_vnd_date) <= {{ max_staleness }}
                then max(wa.eur_vnd_raw) over (partition by wa.last_eur_vnd_date)
        end as eur_vnd_rate,
        case
            when
                wa.last_usd_jpy_date is not null
                and (wa.rate_date - wa.last_usd_jpy_date) <= {{ max_staleness }}
                then max(wa.usd_jpy_raw) over (partition by wa.last_usd_jpy_date)
        end as usd_jpy_rate
    from with_anchors as wa
)

select
    f.rate_date,
    f.usd_vnd_rate::numeric(18, 6) as usd_vnd_rate,
    f.eur_vnd_rate::numeric(18, 6) as eur_vnd_rate,
    f.usd_jpy_rate::numeric(18, 6) as usd_jpy_rate,
    case
        when f.usd_vnd_rate is not null and f.usd_jpy_rate is not null and f.usd_jpy_rate > 0
            then round((f.usd_vnd_rate / f.usd_jpy_rate)::numeric, 6)
    end::numeric(18, 6) as jpy_vnd_rate,
    (
        (f.usd_vnd_raw is null and f.usd_vnd_rate is not null)
        or (f.eur_vnd_raw is null and f.eur_vnd_rate is not null)
        or (f.usd_jpy_raw is null and f.usd_jpy_rate is not null)
    ) as is_forward_filled,
    f.last_usd_vnd_date as fx_source_date,
    greatest(
        case
            when f.last_usd_vnd_date is not null
                then (f.rate_date - f.last_usd_vnd_date)::integer
        end,
        case
            when f.last_eur_vnd_date is not null
                then (f.rate_date - f.last_eur_vnd_date)::integer
        end,
        case
            when f.last_usd_jpy_date is not null
                then (f.rate_date - f.last_usd_jpy_date)::integer
        end
    ) as fx_staleness_days
from filled as f
