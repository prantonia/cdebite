-- Problem 1: unclear order profitability. Day x city x cuisine x restaurant, delivered orders only.
select
    f.order_date_local,
    f.city,
    f.cuisine_type,
    f.restaurant_id,
    r.restaurant_name,
    count(*) as delivered_orders,
    sum(f.total_amount) as gmv,
    sum(f.subtotal_amount) as food_subtotal,
    sum(f.commission_amount) as commission_revenue,
    sum(f.delivery_fee) as delivery_fee_revenue,
    sum(f.discount_amount) as discount_cost,
    sum(f.approved_refund_amount) as refund_cost,
    sum(f.courier_cost) as courier_cost,
    sum(f.net_contribution) as net_contribution,
    round(safe_divide(sum(f.net_contribution), sum(f.total_amount)), 4) as net_margin_pct,
    round(avg(f.net_contribution), 2) as avg_net_contribution_per_order,
    countif(f.net_contribution < 0) as loss_making_orders,
    countif(f.is_unscheduled_delivery) as unscheduled_deliveries,
    sum(f.pending_refund_amount) as pending_refund_exposure
from {{ ref('fct_orders') }} as f
left join {{ ref('dim_restaurants') }} as r using (restaurant_id)
where f.order_outcome = 'delivered'
group by 1, 2, 3, 4, 5
