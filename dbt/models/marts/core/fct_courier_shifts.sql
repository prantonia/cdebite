-- One row per scheduled shift: cost and how many deliveries it actually covered.
with shift_orders as (
    select
        m.shift_id,
        count(*) as orders_in_shift,
        countif(t.is_peak) as peak_orders
    from {{ ref('int_courier_shifts__orders') }} as m
    join {{ ref('int_orders__timings') }} as t using (order_id)
    where m.shift_id is not null
    group by m.shift_id
)

select
    s.shift_id,
    s.courier_id,
    s.city,
    s.vehicle_type,
    s.shift_start_at,
    s.shift_end_at,
    date({{ to_local('s.shift_start_at') }}) as shift_date_local,
    s.shift_hours,
    s.base_hourly_rate,
    s.peak_bonus_per_order,
    coalesce(o.orders_in_shift, 0) as orders_in_shift,
    coalesce(o.peak_orders, 0) as peak_orders,
    {{ money('s.shift_hours * s.base_hourly_rate') }} as base_cost,
    {{ money('coalesce(o.peak_orders, 0) * s.peak_bonus_per_order') }} as peak_bonus_cost,
    {{ money('s.shift_hours * s.base_hourly_rate + coalesce(o.peak_orders, 0) * s.peak_bonus_per_order') }}
        as total_cost,
    round(safe_divide(coalesce(o.orders_in_shift, 0), s.shift_hours), 2) as orders_per_hour
from {{ ref('stg_sheets__courier_shifts') }} as s
left join shift_orders as o using (shift_id)
