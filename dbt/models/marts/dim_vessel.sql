-- One row per ship, with the latest known value of each detail (a "Type 1" dimension: no history).
-- Ships do not send every detail in every message, so each one is looked up separately
-- (latest_known is in macros/).

with ships as (
    select
        mmsi,
        {{ latest_known('vessel_name') }} as vessel_name,
        {{ latest_known('imo') }} as imo,
        {{ latest_known('call_sign') }} as call_sign,
        {{ latest_known('vessel_type') }} as vessel_type,
        {{ latest_known('length_m') }} as length_m,
        {{ latest_known('width_m') }} as width_m,
        {{ latest_known('draft_m') }} as draft_m,
        min(event_time) as first_seen_at,
        max(event_time) as last_seen_at
    from {{ ref('stg_positions') }}
    group by mmsi
)

select
    *,
    case
        when vessel_type between 70 and 79 then 'cargo'
        when vessel_type between 80 and 89 then 'tanker'
        else 'other'
    end as category,
    coalesce(vessel_type between 70 and 89, false) as is_big_ship
from ships
