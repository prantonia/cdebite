-- One row per courier shift. Blank sheet rows were already dropped at extraction; text is cast here.
with source as (
    select * from {{ source('sheets', 'courier_shifts') }}
    where nullif(trim(shift_id), '') is not null
),

typed as (
    select
        trim(shift_id) as shift_id,
        lower(trim(courier_id)) as courier_id,
        initcap(trim(city)) as city,
        lower(trim(vehicle_type)) as vehicle_type,
        {{ sheet_timestamp('shift_start_ts') }} as shift_start_at,
        {{ sheet_timestamp('shift_end_ts') }} as shift_end_at,
        {{ sheet_number('base_hourly_rate') }} as base_hourly_rate,
        {{ sheet_number('peak_bonus_per_order') }} as peak_bonus_per_order
    from source
)

select
    shift_id,
    courier_id,
    city,
    vehicle_type,
    shift_start_at,
    shift_end_at,
    cast(round(timestamp_diff(shift_end_at, shift_start_at, minute) / 60.0, 2) as numeric) as shift_hours,
    base_hourly_rate,
    peak_bonus_per_order
from typed
