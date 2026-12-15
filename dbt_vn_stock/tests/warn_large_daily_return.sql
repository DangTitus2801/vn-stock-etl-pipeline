{{ config(severity='warn', tags=['gold']) }}

select
    symbol,
    trading_date,
    daily_return_pct
from {{ ref('fct_daily_stock_metrics') }}
where abs(daily_return_pct) > 7.5
