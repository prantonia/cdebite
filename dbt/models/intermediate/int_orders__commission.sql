-- Commission at the rate valid on the order's (local) date: SCD Type 2 join on the contract history.
with orders as (
    select o.order_id, o.restaurant_id, o.subtotal_amount, t.order_date_local
    from {{ ref('stg_supabase__orders') }} as o
    join {{ ref('int_orders__timings') }} as t using (order_id)
),

contracts as (
    select * from {{ ref('stg_sheets__restaurant_contracts') }}
)

select
    o.order_id,
    c.contract_id,
    c.commission_pct,
    {{ money('o.subtotal_amount * c.commission_pct / 100') }} as commission_amount
from orders as o
left join contracts as c
    on c.restaurant_id = o.restaurant_id
    and o.order_date_local between c.valid_from and coalesce(c.valid_to, date '9999-12-31')
