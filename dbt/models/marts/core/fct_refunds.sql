select
    r.ticket_id,
    r.order_id,
    o.order_date,
    o.restaurant_id,
    r.refund_reason,
    r.refund_status,
    r.refund_amount,
    round(safe_divide(r.refund_amount, o.total_amount), 2) as refund_share_of_order,
    r.created_at,
    {{ minutes_between('o.delivered_at', 'r.created_at') }} as mins_after_delivery,
    t.total_delivery_mins
from {{ ref('stg_sheets__refunds') }} as r
left join {{ ref('stg_supabase__orders') }} as o using (order_id)
left join {{ ref('int_orders__timings') }} as t using (order_id)
