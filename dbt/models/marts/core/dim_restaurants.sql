with restaurants as (
    select * from {{ ref('stg_supabase__restaurants') }}
),

current_contract as (
    select restaurant_id, commission_pct as current_commission_pct
    from {{ ref('stg_sheets__restaurant_contracts') }}
    where is_current
)

select
    r.restaurant_id,
    r.restaurant_name,
    r.cuisine_type,
    r.city,
    r.latitude,
    r.longitude,
    r.avg_prep_time_mins,
    r.is_active,
    r.created_at,
    c.current_commission_pct
from restaurants as r
left join current_contract as c using (restaurant_id)
