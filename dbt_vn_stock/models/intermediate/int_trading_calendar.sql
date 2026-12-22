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
                select max(eq.trading_date)
                from {{ ref('stg_equity_ohlcv') }} as eq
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

-- The index feed can miss a session, so broad equity trading also proves that the market was open.
market_sessions as (
    select idx.trading_date
    from {{ ref('stg_index_ohlcv') }} as idx
    where idx.index_code = 'VNINDEX'
    union
    select eq.trading_date
    from {{ ref('stg_equity_ohlcv') }} as eq
    where eq.volume > 0
    group by eq.trading_date
    having count(*) * 2 >= (select count(*) from {{ ref('vn30_constituents') }})
),

with_flags as (
    select
        cal.calendar_date,
        extract(isodow from cal.calendar_date)::integer in (6, 7) as is_weekend,
        (hol.holiday_date is not null) as is_holiday,
        hol.holiday_name,
        (ses.trading_date is not null) as is_trading_day
    from calendar_days as cal
    left join {{ ref('vn_market_holidays') }} as hol
        on cal.calendar_date = hol.holiday_date
    left join market_sessions as ses
        on cal.calendar_date = ses.trading_date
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
