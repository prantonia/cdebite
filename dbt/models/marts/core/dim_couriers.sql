-- Couriers. Governance: no name or phone in marts.
with shifts as (
    select courier_id, count(*) as scheduled_shifts, sum(shift_hours) as scheduled_hours
    from {{ ref('stg_sheets__courier_shifts') }}
    group by courier_id
)

select
    c.courier_id,
    c.city,
    c.vehicle_type,
    c.created_at,
    coalesce(s.scheduled_shifts, 0) as scheduled_shifts,
    coalesce(s.scheduled_hours, 0) as scheduled_hours
from {{ ref('stg_supabase__couriers') }} as c
left join shifts as s using (courier_id)
