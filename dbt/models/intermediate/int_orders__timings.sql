-- Order lifecycle in Lisbon local time, split into stages, with peak and lateness flags.
with orders as (
    select * from {{ ref('stg_supabase__orders') }}
),

restaurants as (
    select restaurant_id, city, cuisine_type, avg_prep_time_mins, is_active
    from {{ ref('stg_supabase__restaurants') }}
),

peak_hours as (
    select * from {{ ref('peak_hours') }}
),

timed as (
    select
        o.order_id,
        o.restaurant_id,
        r.city,
        r.cuisine_type,
        r.is_active as restaurant_is_active_now,
        {{ to_local('o.placed_at') }} as placed_at_local,
        date({{ to_local('o.placed_at') }}) as order_date_local,
        extract(hour from {{ to_local('o.placed_at') }}) as order_hour_local,
        format_date('%A', date({{ to_local('o.placed_at') }})) as order_weekday,
        extract(dayofweek from {{ to_local('o.placed_at') }}) in (1, 7) as is_weekend,
        {{ minutes_between('o.placed_at', 'o.preparing_at') }} as accept_mins,
        {{ minutes_between('o.preparing_at', 'o.picked_up_at') }} as prep_mins,
        {{ minutes_between('o.picked_up_at', 'o.delivered_at') }} as transit_mins,
        {{ minutes_between('o.placed_at', 'o.delivered_at') }} as total_delivery_mins,
        r.avg_prep_time_mins
    from orders as o
    left join restaurants as r using (restaurant_id)
)

select
    timed.*,
    round(prep_mins - avg_prep_time_mins, 2) as prep_vs_expected_mins,
    coalesce(p.is_peak, false) as is_peak,
    p.day_part,
    total_delivery_mins > {{ var('late_delivery_threshold_mins') }} as is_late
from timed
left join peak_hours as p on p.hour_of_day = timed.order_hour_local
