-- One row per visit of a cargo ship or tanker to the port: arrive, wait at anchor, dock, leave.
-- Visits of one ship are always more than a day apart, so ship + arrival date is a unique ID.

with stops as (
    select stops.*
    from {{ ref('int_stops') }} as stops
    join {{ ref('dim_vessel') }} as vessels on vessels.mmsi = stops.mmsi
    where vessels.is_big_ship
      and stops.state in ('waiting', 'docked')
),

compared as (
    select
        *,
        lag(ended_at) over (partition by mmsi order by started_at) as last_ended_at
    from stops
),

numbered as (
    -- A long time since the last stop means the ship left and came back: a new visit.
    select
        *,
        sum(
            case
                when started_at <= dateadd('hour', {{ var('same_visit_hours') }}, last_ended_at) then 0
                else 1
            end
        ) over (partition by mmsi order by started_at rows unbounded preceding) as visit_number
    from compared
),

measured as (
    -- A stop that is still going on is measured up to the end of the settled data.
    select
        numbered.*,
        min(case when state = 'docked' then started_at end)
            over (partition by mmsi, visit_number) as first_docked_at,
        datediff('second', started_at, coalesce(ended_at, data_window.settled_until)) / 3600.0 as hours,
        data_window.settled_until
    from numbered
    cross join {{ ref('int_data_window') }} as data_window
),

visits as (
    select
        mmsi,
        visit_number,
        min(started_at) as arrived_at,
        min(first_docked_at) as docked_at,
        case when count(ended_at) = count(*) then max(ended_at) end as departed_at,
        sum(case when state = 'waiting' and (first_docked_at is null or started_at < first_docked_at) then hours else 0 end)
            as wait_hours,
        sum(case when state = 'docked' then hours else 0 end) as berth_hours,
        min_by(saw_start, started_at) as saw_arrival,
        min(settled_until) as settled_until
    from measured
    group by mmsi, visit_number
)

select
    mmsi || '-' || arrived_at::date as port_call_id,
    mmsi,
    arrived_at,
    docked_at,
    departed_at,
    round(wait_hours, 2) as wait_hours,
    round(berth_hours, 2) as berth_hours,
    saw_arrival,
    -- Finished once so much time has passed that another stop would be a new visit.
    coalesce(departed_at < dateadd('hour', -{{ var('same_visit_hours') }}, settled_until), false) as is_finished
from visits
