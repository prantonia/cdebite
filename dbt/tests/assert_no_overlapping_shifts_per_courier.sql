-- A courier cannot be on two shifts at the same time.
select a.courier_id, a.shift_id, b.shift_id as overlapping_shift_id
from {{ ref('stg_sheets__courier_shifts') }} as a
join {{ ref('stg_sheets__courier_shifts') }} as b
    on a.courier_id = b.courier_id
    and a.shift_id < b.shift_id
    and a.shift_start_at < b.shift_end_at
    and b.shift_start_at < a.shift_end_at
