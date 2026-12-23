select
    payment_id,
    order_id,
    attempt_number,
    payment_method,
    payment_status,
    amount,
    currency,
    created_at as attempted_at,
    date(created_at) as attempt_date
from {{ ref('stg_supabase__payments') }}
