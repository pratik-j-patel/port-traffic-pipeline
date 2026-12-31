-- One row per day: what the sea looked like, as six numbers. Together they are the day's vector,
-- which fct_similar_days uses to find the days that looked most like it.

with hours as (
    -- Skip the hours missing from NOAA's files. A normal hour has more than 100 ships.
    select snapshot_at, ships_waiting, ships_docked
    from {{ ref('fct_queue_snapshot') }}
    where ships_heard >= 20
),

drifting as (
    -- Ships standing still at sea at each hour, near the port and far from it.
    select
        hours.snapshot_at,
        count(case when {{ km_from_port('stops') }} <= {{ var('near_port_km') }} then 1 end) as near,
        count(case when {{ km_from_port('stops') }} > {{ var('near_port_km') }} then 1 end) as far
    from hours
    join {{ ref('int_stops') }} as stops
        on stops.started_at <= hours.snapshot_at
        and (stops.ended_at > hours.snapshot_at or stops.ended_at is null)
    join {{ ref('dim_vessel') }} as vessels on vessels.mmsi = stops.mmsi
    where vessels.is_big_ship
      and stops.place = 'open sea'
    group by hours.snapshot_at
),

moving as (
    -- Ships under way in the hour before.
    select
        dateadd('hour', 1, date_trunc('hour', track.event_time)) as snapshot_at,
        count(distinct case when {{ km_from_port('track') }} <= {{ var('near_port_km') }} then track.mmsi end) as near,
        count(distinct case when {{ km_from_port('track') }} > {{ var('near_port_km') }} then track.mmsi end) as far
    from {{ ref('fct_ship_track') }} as track
    where track.activity = 'moving'
    group by 1
),

days as (
    -- The average hour of each day. Days with more than six hours missing are left out.
    select
        hours.snapshot_at::date as day,
        count(*) as hours_used,
        avg(hours.ships_waiting)::float as at_anchor,
        avg(coalesce(drifting.near, 0))::float as drifting_near,
        avg(coalesce(drifting.far, 0))::float as drifting_far,
        avg(hours.ships_docked)::float as docked,
        avg(coalesce(moving.near, 0))::float as moving_near,
        avg(coalesce(moving.far, 0))::float as moving_far
    from hours
    left join drifting on drifting.snapshot_at = hours.snapshot_at
    left join moving on moving.snapshot_at = hours.snapshot_at
    group by 1
    having count(*) >= 18
)

select
    *,
    -- Each number becomes "how far from an average day", in standard deviations. Without this,
    -- the numbers that vary most, such as ships drifting, would decide every match.
    array_construct(
        {% for number in ['at_anchor', 'drifting_near', 'drifting_far', 'docked', 'moving_near', 'moving_far'] -%}
        ({{ number }} - avg({{ number }}) over ()) / stddev({{ number }}) over (){{ '' if loop.last else ',' }}
        {% endfor -%}
    )::vector(float, 6) as day_vector
from days
