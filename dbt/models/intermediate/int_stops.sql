-- One row per stop: a ship waiting, docked, or standing still offshore, from start to end.
-- If a ship goes silent and is next seen in the same state, both parts count as one stop.

with periods as (
    -- A state ends when the ship's next state begins. No next state: it is still going on.
    select
        mmsi,
        state,
        previous_state,
        lat,
        lon,
        started_at as period_start,
        lead(started_at) over (partition by mmsi order by started_at) as period_end
    from {{ ref('stg_state_changes') }}
),

compared as (
    -- Leave out the silences, then put each period next to the one before it.
    select
        *,
        lag(state) over (partition by mmsi order by period_start) as last_state,
        lag(period_end) over (partition by mmsi order by period_start) as last_period_end
    from periods
    where state <> 'unknown'
),

numbered as (
    -- Count up by one at every real change. Periods with the same number are one stop.
    select
        *,
        sum(
            case
                when state = last_state
                    and period_start <= dateadd('hour', {{ var('same_visit_hours') }}, last_period_end)
                then 0
                else 1
            end
        ) over (partition by mmsi order by period_start rows unbounded preceding) as stop_number
    from compared
)

select
    mmsi,
    state,
    min(period_start) as started_at,
    case when count(period_end) = count(*) then max(period_end) end as ended_at,  -- empty: still going on
    min_by(previous_state, period_start) <> 'unknown' as saw_start,
    min_by(lat, period_start) as lat,  -- where the stop began
    min_by(lon, period_start) as lon,
    case
        when state = 'docked' then 'harbor'
        when state = 'waiting' then 'anchorage'
        -- Inside the breakwater, just north of the anchorage outline. Ships anchor there too.
        when min_by(lat, period_start) between 33.739 and 33.775
            and min_by(lon, period_start) between -118.18 and -118.09 then 'anchorage'
        -- Two other places in the area where big ships stop on purpose. Rough boxes are enough.
        when min_by(lat, period_start) between 34.05 and 34.25
            and min_by(lon, period_start) between -119.35 and -119.10 then 'other port'  -- Port Hueneme
        when min_by(lat, period_start) between 33.86 and 33.96
            and min_by(lon, period_start) between -118.56 and -118.38 then 'other port'  -- El Segundo oil moorings
        else 'open sea'
    end as place
from numbered
where state <> 'moving'
group by mmsi, state, stop_number
