{{ config(materialized='view') }}

with ranked as (
    select
        upper(trim(src.symbol)) as symbol,
        src.trading_date::date as trading_date,
        src.open_vnd::numeric(18, 2) as open_adj_vnd,
        src.high_vnd::numeric(18, 2) as high_adj_vnd,
        src.low_vnd::numeric(18, 2) as low_adj_vnd,
        src.close_vnd::numeric(18, 2) as close_adj_vnd,
        src.volume::bigint as volume,
        src._source,
        src._extracted_at,
        src._run_id,
        src._run_type,
        row_number() over (
            partition by upper(trim(src.symbol)), src.trading_date::date
            order by src._extracted_at desc
        ) as row_num
    from {{ source('bronze_raw', 'raw_equity_ohlcv') }} as src
)

select
    ranked.symbol,
    ranked.trading_date,
    ranked.open_adj_vnd,
    ranked.high_adj_vnd,
    ranked.low_adj_vnd,
    ranked.close_adj_vnd,
    ranked.volume,
    ranked._source,
    ranked._extracted_at,
    ranked._run_id,
    ranked._run_type
from ranked
where ranked.row_num = 1
