-- Each promo order checked against the campaign's terms in the Marketing sheet.
with orders as (
    select o.*, t.city, t.order_date_local, t.order_hour_local, t.is_weekend
    from {{ ref('stg_supabase__orders') }} as o
    join {{ ref('int_orders__timings') }} as t using (order_id)
    where o.promo_code is not null
),

promos as (
    select * from {{ ref('stg_sheets__promos') }}
),

promo_cities as (
    select promo_code, city from {{ ref('int_promos__cities') }}
),

checked as (
    select
        o.order_id,
        o.user_id,
        o.promo_code,
        p.campaign_name,
        o.city,
        o.subtotal_amount,
        o.discount_amount,
        case p.discount_type
            when 'percentage' then {{ money('o.subtotal_amount * p.discount_value / 100') }}
            else p.discount_value
        end as expected_discount,
        p.promo_code is null as unknown_promo,
        o.subtotal_amount < p.min_order_subtotal as below_min_subtotal,
        o.order_date_local not between p.start_date and p.end_date as outside_campaign_window,
        p.promo_code is not null and pc.promo_code is null as outside_target_city,
        -- implied by the code names, not written in the terms: reported, not used for eligibility
        o.promo_code = 'LUNCH10' and o.order_hour_local not between 11 and 14 as lunch_code_outside_lunch,
        o.promo_code = 'WEEKEND5' and not o.is_weekend as weekend_code_on_weekday,
        row_number() over (partition by o.user_id, o.promo_code order by o.placed_at) as user_promo_use_number
    from orders as o
    left join promos as p on p.promo_code = o.promo_code
    left join promo_cities as pc on pc.promo_code = o.promo_code and pc.city = o.city
)

select
    *,
    promo_code = 'WELCOME15' and user_promo_use_number > 1 as repeat_welcome_use,
    abs(discount_amount - coalesce(expected_discount, 0)) > 0.01 as discount_mismatch,
    not (
        unknown_promo or below_min_subtotal or outside_campaign_window or outside_target_city
        or (promo_code = 'WELCOME15' and user_promo_use_number > 1)
    ) as is_eligible,
    -- money given away beyond what the terms allow (all of it when the order was not eligible)
    greatest(
        discount_amount - if(
            unknown_promo or below_min_subtotal or outside_campaign_window or outside_target_city
            or (promo_code = 'WELCOME15' and user_promo_use_number > 1),
            0, coalesce(expected_discount, 0)
        ),
        0
    ) as excess_discount
from checked
