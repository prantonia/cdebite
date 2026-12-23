select
    *,
    date(session_start_at) as session_date,
    reached_order_placed as converted
from {{ ref('int_app_events__sessions') }}
