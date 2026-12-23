select
    i.order_item_id,
    i.order_id,
    o.order_date,
    o.restaurant_id,
    i.item_name,
    i.quantity,
    i.unit_price,
    i.line_total
from {{ ref('stg_supabase__order_items') }} as i
join {{ ref('stg_supabase__orders') }} as o using (order_id)
