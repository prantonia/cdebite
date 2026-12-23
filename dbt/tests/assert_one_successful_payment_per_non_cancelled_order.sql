-- Non-cancelled orders must have exactly one successful payment (0 = unpaid, 2+ = double charge).
select f.order_id, coalesce(p.succeeded_attempts, 0) as succeeded_attempts
from {{ ref('fct_orders') }} as f
left join {{ ref('int_payments__order_summary') }} as p using (order_id)
where f.order_outcome != 'cancelled'
  and coalesce(p.succeeded_attempts, 0) != 1
