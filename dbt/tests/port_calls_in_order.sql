-- Arrive, then dock, then depart, and never start a visit before the last one has ended.

with visits as (
    select
        *,
        lag(coalesce(departed_at, '9999-12-31'::timestamp)) over (partition by mmsi order by arrived_at)
            as last_departed_at
    from {{ ref('fct_port_call') }}
)

select *
from visits
where docked_at < arrived_at
    or departed_at < arrived_at
    or departed_at < docked_at
    or arrived_at < last_departed_at
