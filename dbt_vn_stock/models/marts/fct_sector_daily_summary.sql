{{ config(materialized='table') }}

with trading_days as (
    select
        dt.date_key,
        dt.calendar_date as trading_date
    from {{ ref('dim_dates') }} as dt
    where
        dt.is_trading_day = true
        and dt.calendar_date >= date '{{ var("history_start_date") }}'
),

sector_universe as (
    select
        td.date_key,
        td.trading_date,
        comp.symbol,
        comp.icb_industry_name
    from trading_days as td
    inner join {{ ref('vn30_membership') }} as mem
        on td.trading_date between mem.effective_from_date and mem.effective_to_date
    inner join {{ ref('dim_companies') }} as comp
        on
            mem.symbol = comp.symbol
            and td.trading_date between comp.observed_from_date and comp.observed_to_date
)

select
    {{ surrogate_key(['su.trading_date', 'su.icb_industry_name']) }} as sector_date_sk,
    su.date_key,
    su.trading_date,
    su.icb_industry_name,
    count(distinct su.symbol)::integer as listed_tickers,
    count(distinct f.symbol)::integer as active_tickers,
    (count(distinct su.symbol) - count(distinct f.symbol))::integer as halted_tickers,
    round(avg(f.daily_return_pct)::numeric, 4)::numeric(10, 4) as avg_daily_return_pct,
    round(avg(f.excess_return_vs_vnindex_pct)::numeric, 4)::numeric(10, 4)
        as avg_excess_return_vs_vnindex_pct,
    coalesce(round(sum(f.turnover_proxy_vnd)::numeric, 2), 0)::numeric(24, 2)
        as total_turnover_proxy_vnd,
    round(sum(f.turnover_proxy_usd)::numeric, 2)::numeric(24, 2) as total_turnover_proxy_usd
from sector_universe as su
left join {{ ref('fct_daily_stock_metrics') }} as f
    on
        su.trading_date = f.trading_date
        and su.symbol = f.symbol
group by su.date_key, su.trading_date, su.icb_industry_name
