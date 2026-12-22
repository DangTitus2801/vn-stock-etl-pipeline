{{ config(severity='warn', tags=['silver']) }}

-- Weekdays without a session that the holiday seed does not explain, and seeded holidays that traded.
with traded as (
    select
        min(cal.calendar_date) as first_date,
        max(cal.calendar_date) as last_date
    from {{ ref('int_trading_calendar') }} as cal
    where cal.is_trading_day
)

select
    cal.calendar_date,
    cal.is_holiday,
    cal.is_trading_day
from {{ ref('int_trading_calendar') }} as cal
inner join traded as t
    on cal.calendar_date between t.first_date and t.last_date
where
    not cal.is_weekend
    and cal.is_holiday = cal.is_trading_day
