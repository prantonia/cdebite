-- Bridge between dim_promos and city: one row per promo code and city where it is valid.
select * from {{ ref('int_promos__cities') }}
