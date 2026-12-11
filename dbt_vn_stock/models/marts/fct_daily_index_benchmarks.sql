{{ config(materialized='table') }}

with windowed as (
    select
        idx.index_code,
        idx.trading_date,
        idx.open_points,
        idx.high_points,
        idx.low_points,
        idx.close_points,
        idx.volume,
        lag(idx.close_points) over (
            partition by idx.index_code
            order by idx.trading_date
        ) as prev_close_points,
        case
            when
                count(*) over (
                    partition by idx.index_code
                    order by idx.trading_date
                    rows between 19 preceding and current row
                ) = 20
                then round(
                    avg(idx.close_points) over (
                        partition by idx.index_code
                        order by idx.trading_date
                        rows between 19 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_20_points,
        case
            when
                count(*) over (
                    partition by idx.index_code
                    order by idx.trading_date
                    rows between 49 preceding and current row
                ) = 50
                then round(
                    avg(idx.close_points) over (
                        partition by idx.index_code
                        order by idx.trading_date
                        rows between 49 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_50_points,
        case
            when
                count(*) over (
                    partition by idx.index_code
                    order by idx.trading_date
                    rows between 199 preceding and current row
                ) = 200
                then round(
                    avg(idx.close_points) over (
                        partition by idx.index_code
                        order by idx.trading_date
                        rows between 199 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_200_points,
        case
            when
                count(*) over (
                    partition by idx.index_code
                    order by idx.trading_date
                    rows between 251 preceding and current row
                ) >= 200
                then round(
                    max(idx.high_points) over (
                        partition by idx.index_code
                        order by idx.trading_date
                        rows between 251 preceding and current row
                    )::numeric,
                    2
                )
        end as high_52w_points,
        case
            when
                count(*) over (
                    partition by idx.index_code
                    order by idx.trading_date
                    rows between 251 preceding and current row
                ) >= 200
                then round(
                    min(idx.low_points) over (
                        partition by idx.index_code
                        order by idx.trading_date
                        rows between 251 preceding and current row
                    )::numeric,
                    2
                )
        end as low_52w_points
    from {{ ref('stg_index_ohlcv') }} as idx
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
    case
        when w.prev_close_points is not null and w.prev_close_points > 0
            then round(((w.close_points - w.prev_close_points) / w.prev_close_points * 100)::numeric, 4)
    end::numeric(10, 4) as benchmark_return_pct,
    w.sma_20_points::numeric(12, 2) as sma_20_points,
    w.sma_50_points::numeric(12, 2) as sma_50_points,
    w.sma_200_points::numeric(12, 2) as sma_200_points,
    w.high_52w_points::numeric(12, 2) as high_52w_points,
    w.low_52w_points::numeric(12, 2) as low_52w_points
from windowed as w
inner join {{ ref('dim_dates') }} as dt
    on w.trading_date = dt.calendar_date
where w.trading_date >= date '{{ var("history_start_date") }}'
