-- One row per app event, JSON properties parsed, promo normalised.
with source as (
    select * from {{ source('s3', 'app_events') }}
    where true
    qualify row_number() over (partition by event_id order by ingested_at, _loaded_at desc) = 1
)

select
    event_id,
    session_id,
    user_id,
    nullif(trim(order_id), '') as order_id,
    nullif(trim(restaurant_id), '') as restaurant_id,
    lower(trim(event_name)) as event_name,
    event_timestamp as event_at,
    ingested_at,
    date(event_timestamp) as event_date,
    {{ clean_code('promo_code') }} as promo_code,
    lower(trim(device_platform)) as device_platform,
    trim(app_version) as app_version,
    initcap(trim(city)) as city,
    safe_cast(json_value(event_properties, '$.cart_value') as numeric) as cart_value,
    safe_cast(json_value(event_properties, '$.item_count') as int64) as item_count
from source
