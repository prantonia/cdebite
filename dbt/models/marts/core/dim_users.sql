-- Customers. Governance: no name or phone in marts; email kept only as a hash plus its domain.
with users as (
    select * from {{ ref('stg_supabase__users') }}
),

order_stats as (
    select
        user_id,
        min(placed_at) as first_order_at,
        max(placed_at) as last_order_at,
        countif(order_outcome = 'delivered') as delivered_orders,
        count(*) as total_orders
    from {{ ref('stg_supabase__orders') }}
    group by user_id
)

select
    u.user_id,
    to_hex(sha256(u.email)) as email_hash,
    split(u.email, '@')[safe_offset(1)] as email_domain,
    u.city,
    u.account_status,
    u.is_deleted,
    u.signup_at,
    s.first_order_at,
    s.last_order_at,
    coalesce(s.delivered_orders, 0) as delivered_orders,
    coalesce(s.total_orders, 0) as total_orders,
    coalesce(s.delivered_orders, 0) > 1 as is_repeat_customer
from users as u
left join order_stats as s using (user_id)
