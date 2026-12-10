{{ config(materialized='table') }}

select
    {{ surrogate_key(['eq.symbol', 'eq.trading_date']) }} as stock_date_sk,
    comp.company_sk,
    to_char(eq.trading_date, 'YYYYMMDD')::integer as date_key,
    eq.symbol,
    eq.trading_date,
    eq.open_adj_vnd,
    eq.high_adj_vnd,
    eq.low_adj_vnd,
    eq.close_adj_vnd,
    eq.volume,
    (eq.close_adj_vnd * eq.volume)::numeric(24, 2) as turnover_proxy_vnd,
    fx.usd_vnd_rate,
    case
        when fx.usd_vnd_rate is not null and fx.usd_vnd_rate > 0
            then round((eq.close_adj_vnd / fx.usd_vnd_rate)::numeric, 4)
    end::numeric(18, 4) as close_adj_usd,
    fx.is_forward_filled as fx_is_forward_filled
from {{ ref('stg_equity_ohlcv') }} as eq
inner join {{ ref('dim_dates') }} as dt
    on eq.trading_date = dt.calendar_date
inner join {{ ref('dim_companies') }} as comp
    on
        eq.symbol = comp.symbol
        and eq.trading_date between comp.observed_from_date and comp.observed_to_date
left join {{ ref('int_fx_rates_daily_filled') }} as fx
    on eq.trading_date = fx.rate_date
where eq.trading_date >= date '{{ var("history_start_date") }}'
