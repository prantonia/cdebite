{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={'field': 'ping_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['courier_id']
    )
}}
-- Deduplicated GPS pings. Incremental: recent day partitions are rebuilt whole.
select
    ping_id,
    courier_id,
    order_id,
    pinged_at,
    received_at,
    ping_date,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status
from {{ ref('stg_s3__driver_gps_pings') }}
{% if is_incremental() %}
where ping_date >= date_sub(_dbt_max_partition, interval {{ var('incremental_lookback_days') }} day)
{% endif %}
