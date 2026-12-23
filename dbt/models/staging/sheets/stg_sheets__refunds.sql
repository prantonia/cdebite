-- One row per refund ticket. A third of the order ids were typed as '#C2C37A5D-...': repaired here.
with source as (
    select * from {{ source('sheets', 'refunds') }}
    where nullif(trim(ticket_id), '') is not null
)

select
    trim(ticket_id) as ticket_id,
    {{ clean_uuid('order_id') }} as order_id,
    trim(order_id) as order_id_raw,
    lower(trim(reason)) as refund_reason,
    {{ sheet_number('refund_amount') }} as refund_amount,
    lower(trim(status)) as refund_status,
    {{ sheet_timestamp('created_at') }} as created_at
from source
