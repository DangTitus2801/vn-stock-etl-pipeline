{{ config(materialized='view') }}

with ranked as (
    select
        upper(trim(src.index_code)) as index_code,
        src.trading_date::date as trading_date,
        src.open_points::numeric(12, 2) as open_points,
        src.high_points::numeric(12, 2) as high_points,
        src.low_points::numeric(12, 2) as low_points,
        src.close_points::numeric(12, 2) as close_points,
        src.volume::bigint as volume,
        src._source,
        src._extracted_at,
        src._run_id,
        src._run_type,
        row_number() over (
            partition by upper(trim(src.index_code)), src.trading_date::date
            order by src._extracted_at desc
        ) as row_num
    from {{ source('bronze_raw', 'raw_index_ohlcv') }} as src
)

select
    ranked.index_code,
    ranked.trading_date,
    ranked.open_points,
    ranked.high_points,
    ranked.low_points,
    ranked.close_points,
    ranked.volume,
    ranked._source,
    ranked._extracted_at,
    ranked._run_id,
    ranked._run_type
from ranked
where ranked.row_num = 1
