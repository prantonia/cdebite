-- Each delivered order matched to the courier's shift covering its pick-up time (NULL = unscheduled work).
with delivered as (
    select order_id, courier_id, picked_up_at
    from {{ ref('stg_supabase__orders') }}
    where order_outcome = 'delivered' and courier_id is not null
),

shifts as (
    select * from {{ ref('stg_sheets__courier_shifts') }}
)

select
    d.order_id,
    d.courier_id,
    s.shift_id,
    s.shift_id is null as is_unscheduled
from delivered as d
left join shifts as s
    on s.courier_id = d.courier_id
    and d.picked_up_at >= s.shift_start_at
    and d.picked_up_at < s.shift_end_at
where true
qualify row_number() over (partition by d.order_id order by s.shift_start_at) = 1
