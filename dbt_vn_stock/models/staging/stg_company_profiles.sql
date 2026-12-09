{{ config(materialized='view') }}

with ranked_raw as (
    select
        upper(trim(src.symbol)) as symbol,
        src.extracted_date::date as observed_date,
        nullif(trim(src.name_vi), '') as raw_name_vi,
        nullif(trim(src.name_en), '') as raw_name_en,
        upper(nullif(trim(src.exchange_code), '')) as raw_exchange_code,
        nullif(trim(src.icb_industry_code), '') as raw_icb_industry_code,
        nullif(trim(src.icb_industry_name), '') as raw_icb_industry_name,
        src._source,
        src._extracted_at,
        src._run_id,
        src._run_type,
        row_number() over (
            partition by upper(trim(src.symbol))
            order by src.extracted_date desc, src._extracted_at desc
        ) as row_num
    from {{ source('bronze_raw', 'raw_company_profiles') }} as src
)

select
    ranked_raw.symbol,
    ranked_raw.observed_date,
    coalesce(ranked_raw.raw_name_vi, seed.company_name_vi) as company_name_vi,
    coalesce(ranked_raw.raw_name_en, seed.company_name_en) as company_name_en,
    coalesce(ranked_raw.raw_exchange_code, seed.exchange_code) as exchange_code,
    coalesce(ranked_raw.raw_icb_industry_code, '000000') as icb_industry_code,
    coalesce(ranked_raw.raw_icb_industry_name, seed.icb_industry_name) as icb_industry_name,
    ranked_raw._source,
    ranked_raw._extracted_at,
    ranked_raw._run_id,
    ranked_raw._run_type
from ranked_raw
left join {{ ref('vn30_constituents') }} as seed
    on ranked_raw.symbol = seed.symbol
where ranked_raw.row_num = 1
