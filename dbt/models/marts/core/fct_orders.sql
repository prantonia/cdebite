{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        partition_by={'field': 'order_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['city', 'restaurant_id']
    )
}}
-- One row per order with timings, payments, promo checks and net contribution margin.
-- Incremental: only orders updated in the last few days are recomputed (merge on order_id).
-- Run with --full-refresh after back-dated changes to refunds or contracts.

with orders as (
    select * from {{ ref('stg_supabase__orders') }}
    {% if is_incremental() %}
    where updated_at >= timestamp_sub(
        (select max(updated_at) from {{ this }}), interval {{ var('incremental_lookback_days') }} day
    )
    {% endif %}
)

select
    o.order_id,
    o.order_date,
    t.order_date_local,
    t.placed_at_local,
    t.order_hour_local,
    t.order_weekday,
    t.is_weekend,
    t.is_peak,
    t.day_part,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    t.city,
    t.cuisine_type,
    c.contract_id,
    o.promo_code,
    o.order_status,
    o.order_outcome,
    t.restaurant_is_active_now,

    -- timings (minutes)
    t.accept_mins,
    t.prep_mins,
    t.transit_mins,
    t.total_delivery_mins,
    t.prep_vs_expected_mins,
    t.is_late,

    -- payments
    p.payment_method,
    p.payment_attempts,
    p.first_attempt_status,
    p.final_payment_status,
    p.was_retried,
    p.recovered_by_retry,

    -- money (EUR)
    o.subtotal_amount,
    o.delivery_fee,
    o.discount_amount,
    o.total_amount,
    c.commission_pct,
    c.commission_amount,
    coalesce(r.approved_refund_amount, 0) as approved_refund_amount,
    coalesce(r.pending_refund_amount, 0) as pending_refund_amount,
    r.refund_reasons,
    cc.courier_cost,
    coalesce(cc.is_unscheduled, false) as is_unscheduled_delivery,
    pc.expected_discount,
    pc.excess_discount,
    pc.is_eligible as promo_is_eligible,

    -- net contribution: what CDEBite keeps from a delivered order (see README for assumptions)
    if(
        o.order_outcome = 'delivered',
        {{ money(
            'coalesce(c.commission_amount, 0) + o.delivery_fee - o.discount_amount'
            ~ ' - coalesce(r.approved_refund_amount, 0) - coalesce(cc.courier_cost, 0)'
        ) }},
        null
    ) as net_contribution,

    o.placed_at,
    o.delivered_at,
    o.cancelled_at,
    o.updated_at
from orders as o
left join {{ ref('int_orders__timings') }} as t using (order_id)
left join {{ ref('int_orders__commission') }} as c using (order_id)
left join {{ ref('int_payments__order_summary') }} as p using (order_id)
left join {{ ref('int_refunds__by_order') }} as r using (order_id)
left join {{ ref('int_orders__courier_cost') }} as cc using (order_id)
left join {{ ref('int_promos__compliance') }} as pc using (order_id)
