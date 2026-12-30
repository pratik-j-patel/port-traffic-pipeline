-- One row per hour: how many cargo ships and tankers were at anchor, drifting at sea or docked.

with hours as (
    -- Every full hour in the settled data, also hours without any positions.
    select dateadd('hour', numbers.n, date_trunc('hour', data_window.first_position_at)) as snapshot_at
    from {{ ref('int_data_window') }} as data_window
    cross join (
        select row_number() over (order by seq4()) as n
        from table(generator(rowcount => 10000))  -- more than a year of hours
    ) as numbers
    where dateadd('hour', numbers.n, date_trunc('hour', data_window.first_position_at)) <= data_window.settled_until
),

stops as (
    select stops.*
    from {{ ref('int_stops') }} as stops
    join {{ ref('dim_vessel') }} as vessels on vessels.mmsi = stops.mmsi
    where vessels.is_big_ship
),

stopped as (
    -- A stop counts at every full hour between its start and its end.
    select
        hours.snapshot_at,
        count(case when stops.place = 'anchorage' then 1 end) as ships_waiting,
        count(case when stops.place = 'open sea' then 1 end) as ships_drifting,
        count(case when stops.place = 'harbor' then 1 end) as ships_docked,
        count(case when stops.place = 'other port' then 1 end) as ships_at_other_ports
    from hours
    left join stops
        on stops.started_at <= hours.snapshot_at
        and (stops.ended_at > hours.snapshot_at or stops.ended_at is null)
    group by hours.snapshot_at
),

heard as (
    -- Ships that sent at least one position in the hour before the snapshot.
    select
        dateadd('hour', 1, date_trunc('hour', positions.event_time)) as snapshot_at,
        count(distinct positions.mmsi) as ships_heard
    from {{ ref('stg_positions') }} as positions
    join {{ ref('dim_vessel') }} as vessels on vessels.mmsi = positions.mmsi
    where vessels.is_big_ship
    group by 1
)

select
    stopped.*,
    coalesce(heard.ships_heard, 0) as ships_heard
from stopped
left join heard on heard.snapshot_at = stopped.snapshot_at
