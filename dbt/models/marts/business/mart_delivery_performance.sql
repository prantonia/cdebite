-- Problem 2: unexplained delivery delays. Where does the time go, by city, cuisine and hour?
select
    order_date_local,
    city,
    cuisine_type,
    order_hour_local,
    day_part,
    is_peak,
    count(*) as orders,
    countif(order_outcome = 'delivered') as delivered_orders,
    countif(order_outcome = 'cancelled') as cancelled_orders,
    countif(order_outcome = 'incomplete') as incomplete_orders,
    round(avg(accept_mins), 2) as avg_accept_mins,
    round(avg(prep_mins), 2) as avg_prep_mins,
    round(avg(prep_vs_expected_mins), 2) as avg_prep_vs_expected_mins,
    round(avg(transit_mins), 2) as avg_transit_mins,
    round(avg(total_delivery_mins), 2) as avg_total_delivery_mins,
    round(safe_divide(countif(is_late), countif(order_outcome = 'delivered')), 4) as late_rate,
    round(safe_divide(countif(is_unscheduled_delivery), countif(order_outcome = 'delivered')), 4)
        as unscheduled_delivery_rate,
    round(safe_divide(countif(first_attempt_status = 'failed'), count(*)), 4) as first_payment_failure_rate
from {{ ref('fct_orders') }}
group by 1, 2, 3, 4, 5, 6
