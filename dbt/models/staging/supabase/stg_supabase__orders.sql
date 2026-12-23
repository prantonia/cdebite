-- One row per order (latest version), promo normalised, with a simplified outcome.
with source as (
    select * from {{ source('supabase', 'orders') }}
    where true
    qualify row_number() over (partition by order_id order by updated_at desc, _loaded_at desc) = 1
)

select
    order_id,
    user_id,
    restaurant_id,
    nullif(trim(courier_id), '') as courier_id,
    {{ clean_code('promo_code') }} as promo_code,
    lower(trim(order_status)) as order_status,
    case
        when lower(trim(order_status)) = 'delivered' then 'delivered'
        when lower(trim(order_status)) = 'cancelled' then 'cancelled'
        else 'incomplete'  -- placed / preparing / picked_up when extracted
    end as order_outcome,
    {{ money('subtotal_amount') }} as subtotal_amount,
    {{ money('delivery_fee') }} as delivery_fee,
    {{ money('discount_amount') }} as discount_amount,
    {{ money('total_amount') }} as total_amount,
    cast(delivery_latitude as float64) as delivery_latitude,
    cast(delivery_longitude as float64) as delivery_longitude,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    date(placed_at) as order_date,
    updated_at
from source
