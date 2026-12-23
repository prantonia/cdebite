-- A refund can never exceed what the customer paid for the order.
select r.ticket_id, r.refund_amount, o.total_amount
from {{ ref('stg_sheets__refunds') }} as r
join {{ ref('stg_supabase__orders') }} as o using (order_id)
where r.refund_amount > o.total_amount + 0.01
