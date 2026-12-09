{{ config(materialized='table') }}

select
    eq.symbol,
    min(eq.trading_date)::date as first_trading_date,
    max(eq.trading_date)::date as last_trading_date,
    count(*)::integer as total_sessions
from {{ ref('stg_equity_ohlcv') }} as eq
group by eq.symbol
