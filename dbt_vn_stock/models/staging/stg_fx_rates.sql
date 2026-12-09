{{ config(materialized='view') }}

with closed_bars as (
    select
        upper(trim(src.base_currency)) as base_currency,
        upper(trim(src.quote_currency)) as quote_currency,
        src.rate_date::date as rate_date,
        src.rate::numeric(18, 6) as rate,
        src._source,
        src._extracted_at,
        src._run_id,
        src._run_type,
        row_number() over (
            partition by
                upper(trim(src.base_currency)),
                upper(trim(src.quote_currency)),
                src.rate_date::date
            order by src._extracted_at desc
        ) as row_num
    from {{ source('bronze_raw', 'raw_fx_rates') }} as src
    where src.rate_date::date < (src._extracted_at at time zone 'Europe/London')::date
)

select
    closed_bars.base_currency,
    closed_bars.quote_currency,
    closed_bars.rate_date,
    closed_bars.rate,
    closed_bars._source,
    closed_bars._extracted_at,
    closed_bars._run_id,
    closed_bars._run_type
from closed_bars
where closed_bars.row_num = 1
