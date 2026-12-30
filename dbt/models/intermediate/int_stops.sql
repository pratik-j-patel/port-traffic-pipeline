-- One row per stop: a ship waiting, docked, or standing still offshore, from start to end.
-- If a ship goes silent and is next seen in the same state, both parts count as one stop.

with periods as (
    -- A state ends when the ship's next state begins. No next state: it is still going on.
    select
        mmsi,
        state,
        previous_state,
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
    min_by(previous_state, period_start) <> 'unknown' as saw_start
from numbered
where state <> 'moving'
group by mmsi, state, stop_number
