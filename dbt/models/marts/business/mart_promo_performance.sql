-- Problem 3: marketing performance. Spend, repeat behaviour and compliance per promo and city.
with promo_orders as (
    select
        f.promo_code,
        f.city,
        f.user_id,
        f.order_outcome,
        f.discount_amount,
        pc.expected_discount,
        pc.excess_discount,
        pc.is_eligible,
        pc.below_min_subtotal,
        pc.outside_target_city,
        pc.outside_campaign_window,
        pc.repeat_welcome_use,
        pc.discount_mismatch,
        pc.lunch_code_outside_lunch,
        pc.weekend_code_on_weekday
    from {{ ref('fct_orders') }} as f
    join {{ ref('int_promos__compliance') }} as pc using (order_id)
),

user_orders as (
    select user_id, countif(order_outcome = 'delivered') as user_delivered_orders
    from {{ ref('fct_orders') }}
    group by user_id
)

select
    p.promo_code,
    d.campaign_name,
    d.discount_type,
    d.discount_value,
    d.target_city,
    p.city,
    count(*) as promo_orders,
    count(distinct p.user_id) as promo_users,
    count(distinct if(u.user_delivered_orders > 1, p.user_id, null)) as repeat_users,
    count(distinct if(u.user_delivered_orders <= 1, p.user_id, null)) as one_time_users,
    sum(p.discount_amount) as discount_spend,
    sum(p.expected_discount) as discount_per_terms,
    sum(p.excess_discount) as excess_discount,
    countif(not p.is_eligible) as ineligible_orders,
    countif(p.below_min_subtotal) as below_min_subtotal_orders,
    countif(p.outside_target_city) as outside_target_city_orders,
    countif(p.outside_campaign_window) as outside_window_orders,
    countif(p.repeat_welcome_use) as repeat_welcome_uses,
    countif(p.discount_mismatch) as discount_mismatch_orders,
    countif(p.lunch_code_outside_lunch) as lunch_code_outside_lunch_orders,
    countif(p.weekend_code_on_weekday) as weekend_code_on_weekday_orders
from promo_orders as p
left join user_orders as u using (user_id)
left join {{ ref('dim_promos') }} as d using (promo_code)
group by 1, 2, 3, 4, 5, 6
