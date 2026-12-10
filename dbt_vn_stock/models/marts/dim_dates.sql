{{ config(materialized='table') }}

select
    to_char(cal.calendar_date, 'YYYYMMDD')::integer as date_key,
    cal.calendar_date,
    extract(year from cal.calendar_date)::integer as calendar_year,
    extract(quarter from cal.calendar_date)::integer as calendar_quarter,
    extract(month from cal.calendar_date)::integer as calendar_month,
    to_char(cal.calendar_date, 'FMMonth') as month_name,
    extract(isodow from cal.calendar_date)::integer as day_of_week,
    to_char(cal.calendar_date, 'FMDay') as day_name,
    cal.is_weekend,
    cal.is_holiday,
    cal.holiday_name,
    cal.is_trading_day,
    cal.session_seq
from {{ ref('int_trading_calendar') }} as cal
