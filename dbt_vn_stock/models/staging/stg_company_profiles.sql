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
    {% if var('profile_as_of_date', '') | length > 0 %}
        -- Set only by rebuild-from-lake, which replays the snapshot one profile change at a time.
        where src.extracted_date <= date '{{ var("profile_as_of_date") }}'
    {% endif %}
),

latest_live as (
    select
        rr.symbol,
        rr.observed_date,
        rr.raw_name_vi,
        rr.raw_name_en,
        rr.raw_exchange_code,
        rr.raw_icb_industry_code,
        rr.raw_icb_industry_name,
        rr._source,
        rr._extracted_at,
        rr._run_id,
        rr._run_type
    from ranked_raw as rr
    where rr.row_num = 1
)

select
    seed.symbol,
    coalesce(live.observed_date, date '{{ var("warmup_start_date") }}') as observed_date,
    case
        when live.symbol is null then seed.company_name_vi
        else live.raw_name_vi
    end as company_name_vi,
    case
        when live.symbol is null then seed.company_name_en
        else live.raw_name_en
    end as company_name_en,
    case
        when live.symbol is null then seed.exchange_code
        else live.raw_exchange_code
    end as exchange_code,
    case
        when live.symbol is null then '000000'
        else live.raw_icb_industry_code
    end as icb_industry_code,
    case
        when live.symbol is null then seed.icb_industry_name
        else live.raw_icb_industry_name
    end as icb_industry_name,
    (live.symbol is not null) as has_live_profile,
    coalesce(live._source, 'seed') as _source,
    live._extracted_at,
    live._run_id,
    live._run_type
from {{ ref('vn30_constituents') }} as seed
left join latest_live as live
    on seed.symbol = live.symbol
{% if var('profile_as_of_date', '') | length > 0 %}
    -- A ticker without a profile by then may not have been tracked yet, so it gets no version.
    where live.symbol is not null
{% endif %}
