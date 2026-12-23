-- One row per GPS ping. The source repeats ~1% of pings as retries (same ping_id, later received_at):
-- keep the first copy.
with source as (
    select * from {{ source('s3', 'driver_gps_pings') }}
    where true
    qualify row_number() over (partition by ping_id order by received_at, _loaded_at desc) = 1
)

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp as pinged_at,
    received_at,
    date(ping_timestamp) as ping_date,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    lower(trim(courier_status)) as courier_status,
    cast(battery_pct as int64) as battery_pct  -- random noise in the source: not used in analysis
from source
