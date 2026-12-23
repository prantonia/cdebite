-- One row per app session with the funnel stages it reached.
select
    session_id,
    any_value(user_id) as user_id,
    min(event_at) as session_start_at,
    max(event_at) as session_end_at,
    {{ minutes_between('min(event_at)', 'max(event_at)') }} as session_mins,
    any_value(device_platform) as device_platform,
    any_value(city) as city,
    max(promo_code) as promo_code,
    count(distinct app_version) as app_versions_seen,  -- > 1 in most sessions: source data issue
    logical_or(event_name = 'app_opened') as reached_app_opened,
    logical_or(event_name = 'restaurant_viewed') as reached_restaurant_viewed,
    logical_or(event_name = 'item_added') as reached_item_added,
    logical_or(event_name = 'checkout_started') as reached_checkout_started,
    logical_or(event_name = 'order_placed') as reached_order_placed,
    max(order_id) as order_id,
    max(if(event_name = 'order_placed', cart_value, null)) as cart_value,
    max(if(event_name = 'order_placed', item_count, null)) as item_count
from {{ ref('stg_s3__app_events') }}
group by session_id
