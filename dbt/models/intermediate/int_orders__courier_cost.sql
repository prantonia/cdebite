-- Courier cost per delivered order.
--
-- Shift pay is paid whether or not a shift covers many deliveries, and only ~19% of deliveries fall
-- inside a scheduled shift. So the base pay of all shifts in a city on a (local) day is pooled and
-- spread evenly over that city-day's delivered orders. Peak-hour orders add the city-day's average
-- peak bonus. is_unscheduled is kept as a separate flag for the coverage analysis.
with delivered as (
    select
        t.order_id,
        t.city,
        t.order_date_local,
        t.is_peak,
        m.shift_id,
        coalesce(m.is_unscheduled, true) as is_unscheduled
    from {{ ref('int_orders__timings') }} as t
    join {{ ref('stg_supabase__orders') }} as o using (order_id)
    left join {{ ref('int_courier_shifts__orders') }} as m using (order_id)
    where o.order_outcome = 'delivered'
),

shift_pool as (
    select
        city,
        date({{ to_local('shift_start_at') }}) as shift_date_local,
        sum(shift_hours * base_hourly_rate) as base_pay_pool,
        avg(peak_bonus_per_order) as avg_peak_bonus
    from {{ ref('stg_sheets__courier_shifts') }}
    group by 1, 2
),

orders_per_city_day as (
    select city, order_date_local, count(*) as delivered_orders
    from delivered
    group by 1, 2
)

select
    d.order_id,
    d.shift_id,
    d.is_unscheduled,
    d.is_peak,
    {{ money('safe_divide(p.base_pay_pool, n.delivered_orders)') }} as allocated_base_cost,
    {{ money('if(d.is_peak, coalesce(p.avg_peak_bonus, 0), 0)') }} as peak_bonus,
    {{ money('coalesce(safe_divide(p.base_pay_pool, n.delivered_orders), 0)'
             ~ ' + if(d.is_peak, coalesce(p.avg_peak_bonus, 0), 0)') }} as courier_cost
from delivered as d
join orders_per_city_day as n using (city, order_date_local)
left join shift_pool as p
    on p.city = d.city
    and p.shift_date_local = d.order_date_local
