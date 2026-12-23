-- One row per promo campaign. Codes upper-cased so they join to orders and app events.
with source as (
    select * from {{ source('sheets', 'promos') }}
    where nullif(trim(campaign_promo_id), '') is not null
)

select
    trim(campaign_promo_id) as campaign_promo_id,
    trim(campaign_name) as campaign_name,
    {{ clean_code('promo_code') }} as promo_code,
    lower(trim(discount_type)) as discount_type,
    {{ sheet_number('discount_value') }} as discount_value,
    {{ sheet_number('min_order_subtotal') }} as min_order_subtotal,
    {{ sheet_date('start_date') }} as start_date,
    {{ sheet_date('end_date') }} as end_date,
    case when upper(trim(target_city)) = 'ALL' then 'ALL' else initcap(trim(target_city)) end as target_city
from source
