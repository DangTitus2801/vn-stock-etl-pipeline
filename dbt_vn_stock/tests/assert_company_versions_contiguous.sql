{{ config(tags=['silver']) }}

-- Observed-history SCD2 uses inclusive bounds: each next version must start exactly
-- one day after the previous version ends (no gaps, no overlaps) per symbol.
with ordered as (
    select
        v.symbol,
        v.observed_from_date,
        v.observed_to_date,
        lead(v.observed_from_date) over (
            partition by v.symbol
            order by v.observed_from_date
        ) as next_from_date
    from {{ ref('int_company_versions') }} as v
)

select
    o.symbol,
    o.observed_from_date,
    o.observed_to_date,
    o.next_from_date
from ordered as o
where
    o.next_from_date is not null
    and o.next_from_date <> o.observed_to_date + 1
