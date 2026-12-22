{{ config(materialized='table') }}

select
    ver.company_sk,
    ver.symbol,
    ver.company_name_vi,
    ver.company_name_en,
    ver.exchange_code,
    ver.icb_industry_code,
    coalesce(seed.icb_industry_name, ver.icb_industry_name) as icb_industry_name,
    ver.observed_from_date,
    ver.observed_to_date,
    ver.is_current,
    ver.is_backdated
from {{ ref('int_company_versions') }} as ver
-- The live profile's industry is free text; the seed holds the curated sector names.
left join {{ ref('vn30_constituents') }} as seed
    on ver.symbol = seed.symbol
