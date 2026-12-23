{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['event_name', 'city']
    )
}}
-- Incremental: only recent day partitions are rebuilt (replaced whole), so reruns never duplicate.
select *
from {{ ref('stg_s3__app_events') }}
{% if is_incremental() %}
where event_date >= date_sub(_dbt_max_partition, interval {{ var('incremental_lookback_days') }} day)
{% endif %}
