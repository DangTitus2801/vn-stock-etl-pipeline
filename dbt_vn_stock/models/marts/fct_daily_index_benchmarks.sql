{{ config(materialized='table') }}

with with_lags as (
    select
        idx.index_code,
        idx.trading_date,
        idx.open_points,
        idx.high_points,
        idx.low_points,
        idx.close_points,
        idx.volume,
        cal.session_seq,
        min(idx.trading_date) over (
            partition by idx.index_code
        ) as first_trading_date,
        lag(idx.close_points) over (
            partition by idx.index_code
            order by idx.trading_date
        ) as prev_close_points,
        lag(cal.session_seq) over (
            partition by idx.index_code
            order by idx.trading_date
        ) as prev_session_seq
    from {{ ref('stg_index_ohlcv') }} as idx
    inner join {{ ref('int_trading_calendar') }} as cal
        on idx.trading_date = cal.calendar_date
),

windowed as (
    select
        wl.index_code,
        wl.trading_date,
        wl.open_points,
        wl.high_points,
        wl.low_points,
        wl.close_points,
        wl.volume,
        wl.prev_close_points,
        case
            when wl.prev_session_seq is not null and wl.session_seq is not null
                then (wl.session_seq - wl.prev_session_seq - 1)::integer
        end as gap_sessions,
        case
            when
                count(*) over (
                    partition by wl.index_code
                    order by wl.trading_date
                    rows between 19 preceding and current row
                ) = 20
                then round(
                    avg(wl.close_points) over (
                        partition by wl.index_code
                        order by wl.trading_date
                        rows between 19 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_20_points,
        case
            when
                count(*) over (
                    partition by wl.index_code
                    order by wl.trading_date
                    rows between 49 preceding and current row
                ) = 50
                then round(
                    avg(wl.close_points) over (
                        partition by wl.index_code
                        order by wl.trading_date
                        rows between 49 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_50_points,
        case
            when
                count(*) over (
                    partition by wl.index_code
                    order by wl.trading_date
                    rows between 199 preceding and current row
                ) = 200
                then round(
                    avg(wl.close_points) over (
                        partition by wl.index_code
                        order by wl.trading_date
                        rows between 199 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_200_points,
        case
            when
                wl.first_trading_date is not null
                and (wl.trading_date - wl.first_trading_date) >= 364
                then round(
                    max(wl.high_points) over (
                        partition by wl.index_code
                        order by wl.trading_date
                        range between interval '364 days' preceding and current row
                    )::numeric,
                    2
                )
        end as high_52w_points,
        case
            when
                wl.first_trading_date is not null
                and (wl.trading_date - wl.first_trading_date) >= 364
                then round(
                    min(wl.low_points) over (
                        partition by wl.index_code
                        order by wl.trading_date
                        range between interval '364 days' preceding and current row
                    )::numeric,
                    2
                )
        end as low_52w_points
    from with_lags as wl
)

select
    {{ surrogate_key(['w.index_code', 'w.trading_date']) }} as index_date_sk,
    dt.date_key,
    w.index_code,
    w.trading_date,
    w.open_points,
    w.high_points,
    w.low_points,
    w.close_points,
    w.volume,
    w.gap_sessions,
    case
        when
            w.prev_close_points is not null
            and w.prev_close_points > 0
            and w.gap_sessions = 0
            then round(((w.close_points - w.prev_close_points) / w.prev_close_points * 100)::numeric, 4)
    end::numeric(10, 4) as daily_return_pct,
    w.sma_20_points::numeric(12, 2) as sma_20_points,
    w.sma_50_points::numeric(12, 2) as sma_50_points,
    w.sma_200_points::numeric(12, 2) as sma_200_points,
    w.high_52w_points::numeric(12, 2) as high_52w_points,
    w.low_52w_points::numeric(12, 2) as low_52w_points,
    case
        when w.high_52w_points is not null and w.high_52w_points > 0
            then round(((w.close_points / w.high_52w_points - 1) * 100)::numeric, 4)
    end::numeric(10, 4) as drawdown_52w_pct
from windowed as w
inner join {{ ref('dim_dates') }} as dt
    on w.trading_date = dt.calendar_date
where w.trading_date >= date '{{ var("history_start_date") }}'
