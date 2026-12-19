{{ config(materialized='table') }}

{% set future_days = var('dim_dates_future_days', 30) %}

with bounds as (
    select
        date '{{ var("history_start_date") }}' as start_date,
        greatest(
            (
                select max(c.calendar_date)
                from {{ ref('int_trading_calendar') }} as c
                where c.is_trading_day
            ),
            (
                select max(fx.rate_date)
                from {{ ref('stg_fx_rates') }} as fx
            ),
            date '{{ var("history_start_date") }}'
        ) + {{ future_days }} as end_date
),

date_spine as (
    select gs::date as calendar_date
    from bounds
    cross join generate_series(start_date, end_date, interval '1 day') as gs
)

select
    to_char(ds.calendar_date, 'YYYYMMDD')::integer as date_key,
    ds.calendar_date,
    extract(year from ds.calendar_date)::integer as calendar_year,
    extract(quarter from ds.calendar_date)::integer as calendar_quarter,
    extract(month from ds.calendar_date)::integer as calendar_month,
    to_char(ds.calendar_date, 'FMMonth') as month_name,
    extract(isodow from ds.calendar_date)::integer as day_of_week,
    to_char(ds.calendar_date, 'FMDay') as day_name,
    extract(isodow from ds.calendar_date)::integer in (6, 7) as is_weekend,
    (hol.holiday_date is not null) as is_holiday,
    hol.holiday_name,
    coalesce(cal.is_trading_day, false) as is_trading_day,
    cal.session_seq
from date_spine as ds
left join {{ ref('int_trading_calendar') }} as cal
    on ds.calendar_date = cal.calendar_date
left join {{ ref('vn_market_holidays') }} as hol
    on ds.calendar_date = hol.holiday_date
