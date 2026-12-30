-- One row: the period in which every ship's state is settled.
-- A new state is saved up to an hour late: it must last 30 minutes, and Spark then waits another
-- 30 minutes for late positions. So the last hour of data is not counted yet.

select
    min(event_time) as first_position_at,
    dateadd('hour', -1, max(event_time)) as settled_until
from {{ ref('stg_positions') }}
