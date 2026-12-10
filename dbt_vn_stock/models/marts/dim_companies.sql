{{ config(materialized='table') }}

select
    ver.company_sk,
    ver.symbol,
    ver.company_name_vi,
    ver.company_name_en,
    ver.exchange_code,
    ver.icb_industry_code,
    ver.icb_industry_name,
    ver.observed_from_date,
    ver.observed_to_date,
    ver.is_current,
    ver.is_backdated
from {{ ref('int_company_versions') }} as ver
