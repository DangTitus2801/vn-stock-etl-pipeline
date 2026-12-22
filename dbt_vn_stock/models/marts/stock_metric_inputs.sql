{{ config(materialized='table') }}

-- Every (symbol, trading_date) that fct_daily_stock_metrics must hold, with the source values that
-- fact copies. Comparing the two finds Gold rows that went stale; see macros/delete_stale_symbols.sql.
-- This must stay a table: dbt drops the marts with cascade, and parallel drops that reach the same
-- dependent view can deadlock.
with sessions as (
    select
        eq.symbol,
        eq.trading_date,
        eq.open_adj_vnd,
        eq.high_adj_vnd,
        eq.low_adj_vnd,
        eq.close_adj_vnd,
        eq.volume,
        cal.session_seq,
        lag(eq.trading_date) over (
            partition by eq.symbol
            order by eq.trading_date
        ) as previous_observation_date,
        lag(eq.close_adj_vnd) over (
            partition by eq.symbol
            order by eq.trading_date
        ) as prev_close_vnd,
        lag(cal.session_seq) over (
            partition by eq.symbol
            order by eq.trading_date
        ) as prev_session_seq
    from {{ ref('stg_equity_ohlcv') }} as eq
    inner join {{ ref('int_trading_calendar') }} as cal
        on eq.trading_date = cal.calendar_date
)

select
    comp.company_sk,
    ses.symbol,
    ses.trading_date,
    ses.open_adj_vnd,
    ses.high_adj_vnd,
    ses.low_adj_vnd,
    ses.close_adj_vnd,
    ses.volume,
    ses.previous_observation_date,
    ses.prev_close_vnd,
    (ses.session_seq - ses.prev_session_seq - 1)::integer as gap_sessions,
    fx.usd_vnd_rate,
    coalesce(fx.is_forward_filled, false) as fx_is_forward_filled,
    (mem.symbol is not null) as is_vn30_member_on_date,
    idx.daily_return_pct as benchmark_return_pct
from sessions as ses
inner join {{ ref('dim_dates') }} as dt
    on ses.trading_date = dt.calendar_date
inner join {{ ref('dim_companies') }} as comp
    on
        ses.symbol = comp.symbol
        and ses.trading_date between comp.observed_from_date and comp.observed_to_date
left join {{ ref('fct_fx_rates_daily') }} as fx
    on ses.trading_date = fx.rate_date
left join {{ ref('fct_daily_index_benchmarks') }} as idx
    on ses.trading_date = idx.trading_date and idx.index_code = 'VNINDEX'
left join {{ ref('vn30_membership') }} as mem
    on
        ses.symbol = mem.symbol
        and ses.trading_date between mem.effective_from_date and mem.effective_to_date
