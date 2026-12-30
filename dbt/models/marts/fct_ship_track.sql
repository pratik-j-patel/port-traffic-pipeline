-- The positions the dashboard map draws: cargo ships and tankers only, thinned out.
-- A ship reports about once a minute, far more than the eye can follow in a replay of five months.

with labelled as (
    -- What was the ship doing at each position? Inside a stop: the place of the stop. Otherwise: moving.
    select
        positions.mmsi,
        positions.event_time,
        positions.lat,
        positions.lon,
        positions.heading_degrees,
        coalesce(stops.place, 'moving') as activity,
        stops.started_at as stop_started_at,
        case
            when stops.place is not null then 360
            when positions.lat between 33.50 and 33.80 and positions.lon between -118.45 and -117.95 then 10
            else 30
        end as keep_every_minutes
    from {{ ref('stg_positions') }} as positions
    join {{ ref('dim_vessel') }} as vessels on vessels.mmsi = positions.mmsi
    left join {{ ref('int_stops') }} as stops
        on stops.mmsi = positions.mmsi
        and positions.event_time >= stops.started_at
        and (positions.event_time < stops.ended_at or stops.ended_at is null)
    where vessels.is_big_ship
),

slots as (
    -- Cut time into slots of that length. Positions with the same slot number are neighbours.
    select
        *,
        floor(date_part('epoch_second', event_time) / (keep_every_minutes * 60)) as slot
    from labelled
)

-- Keep the first position of each slot.
select
    mmsi,
    min(event_time) as event_time,
    min_by(lat, event_time) as lat,
    min_by(lon, event_time) as lon,
    min_by(heading_degrees, event_time) as heading_degrees,  -- empty if the ship did not send it
    activity
from slots
group by mmsi, activity, stop_started_at, keep_every_minutes, slot
