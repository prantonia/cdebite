-- One row per payment attempt (latest version). Retries are separate attempts, not duplicates.
with source as (
    select * from {{ source('supabase', 'payments') }}
    where true
    qualify row_number() over (partition by payment_id order by updated_at desc, _loaded_at desc) = 1
)

select
    payment_id,
    order_id,
    lower(trim(payment_method)) as payment_method,
    lower(trim(payment_status)) as payment_status,
    {{ money('amount') }} as amount,
    upper(trim(currency)) as currency,
    trim(provider_txn_ref) as provider_txn_ref,
    cast(attempt_number as int64) as attempt_number,
    created_at,
    updated_at
from source
