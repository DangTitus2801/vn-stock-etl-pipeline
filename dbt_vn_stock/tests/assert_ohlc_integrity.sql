{{ config(tags=['gold']) }}

select
    'fct_daily_stock_metrics'::text as model_name,
    symbol::text as key_code,
    trading_date
from {{ ref('fct_daily_stock_metrics') }}
where
    low_adj_vnd <= 0
    or high_adj_vnd < greatest(open_adj_vnd, close_adj_vnd)
    or low_adj_vnd > least(open_adj_vnd, close_adj_vnd)
    or volume < 0
union all
select
    'fct_daily_index_benchmarks'::text as model_name,
    index_code::text as key_code,
    trading_date
from {{ ref('fct_daily_index_benchmarks') }}
where
    low_points <= 0
    or high_points < greatest(open_points, close_points)
    or low_points > least(open_points, close_points)
    or volume < 0
