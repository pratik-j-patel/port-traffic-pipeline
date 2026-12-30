-- One row each time a ship changed state.

select
    mmsi,
    state,
    previous_state,
    event_time as started_at,
    lat,
    lon
from {{ source('raw', 'state_changes') }}
