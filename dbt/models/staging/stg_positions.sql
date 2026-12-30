-- Every believable ship position: the clean positions minus the impossible jumps.

select
    mmsi,
    event_time,
    lat,
    lon,
    sog as speed_knots,
    heading as heading_degrees,
    vessel_name,
    imo,
    call_sign,
    vessel_type,
    length as length_m,
    width as width_m,
    draft as draft_m
from {{ source('raw', 'positions') }} as positions
where not exists (
    select 1
    from {{ source('raw', 'bad_positions') }} as bad
    where bad.mmsi = positions.mmsi
      and bad.event_time = positions.event_time
      and bad.lat = positions.lat
      and bad.lon = positions.lon
)
