-- One row per promo code and city where the code may be used.
-- The Marketing sheet stores target_city as one city or 'ALL'. 'ALL' is expanded
-- to every city CDEBite operates in, taken from the restaurants table so that a
-- new city is picked up on the next run without editing this model.
with promos as (
    select promo_code, target_city from {{ ref('stg_sheets__promos') }}
),

cities as (
    select distinct city from {{ ref('stg_supabase__restaurants') }}
    where city is not null
)

select
    p.promo_code,
    c.city,
    p.target_city = 'ALL' as is_from_all_cities
from promos as p
join cities as c
    on p.target_city = 'ALL' or c.city = p.target_city
