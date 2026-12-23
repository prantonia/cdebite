-- One row per restaurant (latest version).
with source as (
    select * from {{ source('supabase', 'restaurants') }}
    where true
    qualify row_number() over (partition by restaurant_id order by updated_at desc, _loaded_at desc) = 1
)

select
    restaurant_id,
    trim(restaurant_name) as restaurant_name,
    trim(cuisine_type) as cuisine_type,
    initcap(trim(city)) as city,
    trim(street_address) as street_address,
    cast(latitude as float64) as latitude,
    cast(longitude as float64) as longitude,
    cast(avg_prep_time_mins as int64) as avg_prep_time_mins,
    cast(is_active as bool) as is_active,
    created_at,
    updated_at
from source
