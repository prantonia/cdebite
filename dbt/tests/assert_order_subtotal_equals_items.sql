-- An order's subtotal must equal the sum of its line items.
select o.order_id, o.subtotal_amount, sum(i.line_total) as items_total
from {{ ref('stg_supabase__orders') }} as o
join {{ ref('stg_supabase__order_items') }} as i using (order_id)
group by o.order_id, o.subtotal_amount
having abs(o.subtotal_amount - sum(i.line_total)) > 0.01
