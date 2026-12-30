-- Each change must start from the state the change before it ended in ("unknown" for a ship's first).
-- A missing or doubled change breaks the chain.

with chained as (
    select
        *,
        lag(state, 1, 'unknown') over (partition by mmsi order by started_at) as expected_previous_state
    from {{ ref('stg_state_changes') }}
)

select *
from chained
where previous_state <> expected_previous_state
