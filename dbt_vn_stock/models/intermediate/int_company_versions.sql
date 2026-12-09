{{ config(materialized='table') }}

with ordered as (
    select
        snp.dbt_scd_id,
        snp.symbol,
        snp.observed_date,
        snp.company_name_vi,
        snp.company_name_en,
        snp.exchange_code,
        snp.icb_industry_code,
        snp.icb_industry_name,
        snp.dbt_valid_from,
        snp.dbt_valid_to,
        row_number() over (
            partition by snp.symbol
            order by snp.dbt_valid_from asc
        ) as version_num
    from {{ ref('snp_company_profiles') }} as snp
),

anchored as (
    select
        ord.*,
        case
            when ord.version_num = 1 then date '1900-01-01'
            else coalesce(ord.observed_date, ord.dbt_valid_from::date)
        end as observed_from_date
    from ordered as ord
),

with_bounds as (
    select
        anc.symbol,
        anc.company_name_vi,
        anc.company_name_en,
        anc.exchange_code,
        anc.icb_industry_code,
        anc.icb_industry_name,
        anc.observed_from_date,
        coalesce(
            (
                lead(anc.observed_from_date) over (
                    partition by anc.symbol
                    order by anc.dbt_valid_from asc
                ) - interval '1 day'
            )::date,
            date '9999-12-31'
        ) as observed_to_date,
        (anc.dbt_valid_to is null) as is_current,
        (anc.version_num = 1) as is_backdated,
        anc.dbt_valid_from,
        anc.dbt_valid_to,
        {{ surrogate_key(['anc.symbol', 'anc.dbt_valid_from']) }} as company_sk
    from anchored as anc
)

select
    wb.company_sk,
    wb.symbol,
    wb.company_name_vi,
    wb.company_name_en,
    wb.exchange_code,
    wb.icb_industry_code,
    wb.icb_industry_name,
    wb.observed_from_date,
    wb.observed_to_date,
    wb.is_current,
    wb.is_backdated,
    wb.dbt_valid_from,
    wb.dbt_valid_to
from with_bounds as wb
where wb.observed_from_date <= wb.observed_to_date
