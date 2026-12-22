{{ config(tags=['silver']) }}

-- The basket only changes on interval boundaries, so checking those covers every day in between.
with boundaries as (
    select mem.effective_from_date as as_of_date
    from {{ ref('vn30_membership') }} as mem
    union
    select mem.effective_to_date + 1 as as_of_date
    from {{ ref('vn30_membership') }} as mem
    where mem.effective_to_date < date '9999-12-31'
)

select
    b.as_of_date,
    count(mem.symbol) as member_count
from boundaries as b
left join {{ ref('vn30_membership') }} as mem
    on b.as_of_date between mem.effective_from_date and mem.effective_to_date
group by b.as_of_date
having count(mem.symbol) <> 30
