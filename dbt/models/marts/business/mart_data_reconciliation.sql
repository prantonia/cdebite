-- Problem 4: can the numbers be trusted? One row per reconciliation check, with expected vs actual.
with checks as (
    select 'orders: app sessions vs orders' as check_name,
        (select count(*) from {{ ref('fct_orders') }}) as expected,
        (select count(*) from {{ ref('fct_sessions') }} where converted) as actual,
        'Every order should come from one app session that reached order_placed.' as note

    union all
    select 'payments: orders with a payment record',
        (select count(*) from {{ ref('fct_orders') }}),
        (select count(distinct order_id) from {{ ref('fct_payment_attempts') }}),
        'Each order should have at least one payment attempt.'

    union all
    select 'payments: non-cancelled orders with exactly one successful payment',
        (select count(*) from {{ ref('fct_orders') }} where order_outcome != 'cancelled'),
        (select count(*) from {{ ref('int_payments__order_summary') }} as p
            join {{ ref('fct_orders') }} as f using (order_id)
            where f.order_outcome != 'cancelled' and p.succeeded_attempts = 1),
        'Double charges or unpaid orders show up as a difference.'

    union all
    select 'payments: cancelled orders explained by failed payment',
        (select count(*) from {{ ref('fct_orders') }} where order_outcome = 'cancelled'),
        (select count(*) from {{ ref('fct_orders') }}
            where order_outcome = 'cancelled' and final_payment_status = 'failed'),
        'Profiling found every cancellation follows a failed payment.'

    union all
    select 'refunds: tickets that match an order after id repair',
        (select count(*) from {{ ref('stg_sheets__refunds') }}),
        (select count(*) from {{ ref('fct_refunds') }} where order_date is not null),
        'Order ids in the refund sheet were typed as #UPPERCASE; staging repairs them.'

    union all
    select 'gps: retry duplicates removed',
        (select count(*) from {{ source('s3', 'driver_gps_pings') }}),
        (select count(*) from {{ ref('stg_s3__driver_gps_pings') }}),
        'Difference = duplicate pings removed in staging (not an error).'

    union all
    select 'orders: placed at a restaurant that is now inactive',
        0,
        (select count(*) from {{ ref('fct_orders') }} where not restaurant_is_active_now),
        'Inactive restaurants should not receive orders: a source system issue.'

    union all
    select 'deliveries: outside any scheduled courier shift',
        0,
        (select count(*) from {{ ref('fct_orders') }} where is_unscheduled_delivery),
        'Couriers working unscheduled, or an incomplete shift tracker.'

    union all
    select 'promos: orders given a discount the terms do not allow',
        0,
        (select count(*) from {{ ref('int_promos__compliance') }} where excess_discount > 0),
        'Promo rules are not enforced at checkout.'

    union all
    select 'pipeline: failed extract/load tasks in the last 7 days',
        0,
        (select count(*) from {{ source('ops', 'ingestion_audit') }}
            where status = 'failed' and started_at >= timestamp_sub(current_timestamp(), interval 7 day)),
        'From ops.ingestion_audit.'

    union all
    select 'pipeline: source deletes detected in the last 7 days',
        0,
        (select count(*) from {{ source('ops', 'ingestion_audit') }}
            where status = 'warning' and message like '%deleted%'
            and started_at >= timestamp_sub(current_timestamp(), interval 7 day)),
        'Row counts that fell at the source (watermarks cannot see deletes).'

    union all
    select 'pipeline: lake files not yet loaded into the warehouse',
        0,
        (select count(*) from {{ source('ops', 'lake_files') }} where loaded_at is null),
        'Should be 0 after a successful run.'
)

select
    check_name,
    expected,
    actual,
    actual - expected as difference,
    case when actual = expected then 'match' else 'mismatch' end as status,
    note,
    current_timestamp() as checked_at
from checks
