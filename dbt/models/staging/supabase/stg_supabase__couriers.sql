-- One row per courier (no updated_at in the source, so the latest load wins).
with source as (
    select * from {{ source('supabase', 'couriers') }}
    where true
    qualify row_number() over (partition by courier_id order by _loaded_at desc) = 1
)

select
    courier_id,
    trim(full_name) as full_name,
    {{ phone_digits('phone_number') }} as phone_digits,
    {{ phone_extension('phone_number') }} as phone_extension,
    initcap(trim(city)) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    created_at
from source
