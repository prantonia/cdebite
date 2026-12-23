-- One row per order with its refund ticket(s). Only approved refunds count against margin.
select
    order_id,
    count(*) as refund_tickets,
    sum(if(refund_status = 'approved', refund_amount, 0)) as approved_refund_amount,
    sum(if(refund_status = 'pending', refund_amount, 0)) as pending_refund_amount,
    string_agg(distinct refund_reason, ', ') as refund_reasons
from {{ ref('stg_sheets__refunds') }}
group by order_id
