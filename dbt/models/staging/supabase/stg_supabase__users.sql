-- One row per customer (latest version). Phones parsed; PII blanked for deleted accounts (right to erasure).
with source as (
    select * from {{ source('supabase', 'users') }}
    where true
    qualify row_number() over (partition by user_id order by updated_at desc, _loaded_at desc) = 1
)

select
    user_id,
    if(account_status = 'deleted', null, trim(full_name)) as full_name,
    if(account_status = 'deleted', null, lower(trim(email))) as email,
    if(account_status = 'deleted', null, {{ phone_digits('phone_number') }}) as phone_digits,
    if(account_status = 'deleted', null, {{ phone_extension('phone_number') }}) as phone_extension,
    initcap(trim(city)) as city,
    lower(trim(account_status)) as account_status,
    lower(trim(account_status)) = 'deleted' as is_deleted,
    signup_at,
    updated_at
from source
