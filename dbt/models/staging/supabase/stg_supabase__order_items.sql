-- One row per order line.
with source as (
    select * from {{ source('supabase', 'order_items') }}
    where true
    qualify row_number() over (partition by order_item_id order by _loaded_at desc) = 1
)

select
    order_item_id,
    order_id,
    trim(item_name) as item_name,
    initcap(trim(item_category)) as item_category,  -- recorded per order line; not fixed per item_name (confirmed by CDEBite)
    cast(quantity as int64) as quantity,
    {{ money('unit_price') }} as unit_price,
    {{ money('line_total') }} as line_total,
    created_at
from source
