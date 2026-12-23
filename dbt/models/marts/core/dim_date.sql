{{ config(materialized='table') }}

with spine as (
    {{ dbt_utils.date_spine(datepart="day", start_date="cast('2025-09-01' as date)", end_date="cast('2027-01-01' as date)") }}
)

select
    cast(date_day as date) as date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as month,
    format_date('%B', date_day) as month_name,
    extract(day from date_day) as day_of_month,
    extract(isoweek from date_day) as iso_week,
    format_date('%A', date_day) as weekday_name,
    extract(dayofweek from date_day) in (1, 7) as is_weekend
from spine
