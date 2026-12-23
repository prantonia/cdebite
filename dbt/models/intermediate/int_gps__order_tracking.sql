-- GPS trail per order: ping count, timing, average speed and distance covered.
with pings as (
    select
        *,
        st_geogpoint(longitude, latitude) as point,
        lag(st_geogpoint(longitude, latitude)) over (partition by order_id order by pinged_at) as previous_point
    from {{ ref('stg_s3__driver_gps_pings') }}
)

select
    order_id,
    any_value(courier_id) as courier_id,
    count(*) as ping_count,
    min(pinged_at) as first_ping_at,
    max(pinged_at) as last_ping_at,
    round(avg(speed_kmh), 2) as avg_speed_kmh,
    round(avg(accuracy_m), 2) as avg_accuracy_m,
    round(sum(coalesce(st_distance(previous_point, point), 0)) / 1000, 3) as distance_km
from pings
group by order_id
