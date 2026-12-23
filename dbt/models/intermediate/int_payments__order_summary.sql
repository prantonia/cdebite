-- One row per order summarising its payment attempts (retries are separate rows in the source).
with attempts as (
    select * from {{ ref('stg_supabase__payments') }}
)

select
    order_id,
    count(*) as payment_attempts,
    max(if(attempt_number = 1, payment_status, null)) as first_attempt_status,
    array_agg(payment_status order by attempt_number desc limit 1)[offset(0)] as final_payment_status,
    max(if(attempt_number = 1, payment_method, null)) as payment_method,
    count(*) > 1 as was_retried,
    max(if(attempt_number = 1, payment_status, null)) = 'failed'
        and logical_or(payment_status = 'succeeded') as recovered_by_retry,
    sum(if(payment_status = 'succeeded', amount, 0)) as amount_paid,
    countif(payment_status = 'succeeded') as succeeded_attempts
from attempts
group by order_id
