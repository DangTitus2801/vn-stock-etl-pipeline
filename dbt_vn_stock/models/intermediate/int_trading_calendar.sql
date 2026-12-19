{{ config(materialized='table') }}

with bounds as (
    select
        date '{{ var("warmup_start_date") }}' as start_date,
        greatest(
            (now() at time zone 'Asia/Ho_Chi_Minh')::date,
            (
                select max(idx.trading_date)
                from {{ ref('stg_index_ohlcv') }} as idx
                where idx.index_code = 'VNINDEX'
            ),
            (
                select max(fx.rate_date)
                from {{ ref('stg_fx_rates') }} as fx
            ),
            date '{{ var("history_start_date") }}'
        ) as end_date
),

calendar_days as (
    select gs::date as calendar_date
    from bounds
    cross join generate_series(start_date, end_date, interval '1 day') as gs
),

vnindex_sessions as (
    select distinct idx.trading_date
    from {{ ref('stg_index_ohlcv') }} as idx
    where idx.index_code = 'VNINDEX'
),

with_flags as (
    select
        cal.calendar_date,
        extract(isodow from cal.calendar_date)::integer in (6, 7) as is_weekend,
        (hol.holiday_date is not null) as is_holiday,
        hol.holiday_name,
        (vni.trading_date is not null) as is_trading_day
    from calendar_days as cal
    left join {{ ref('vn_market_holidays') }} as hol
        on cal.calendar_date = hol.holiday_date
    left join vnindex_sessions as vni
        on cal.calendar_date = vni.trading_date
)

select
    wf.calendar_date,
    wf.is_weekend,
    wf.is_holiday,
    wf.holiday_name,
    wf.is_trading_day,
    case
        when wf.is_trading_day
            then (
                sum(case when wf.is_trading_day then 1 else 0 end)
                    over (
                        order by wf.calendar_date
                        rows between unbounded preceding and current row
                    )
            )::integer
    end as session_seq
from with_flags as wf
