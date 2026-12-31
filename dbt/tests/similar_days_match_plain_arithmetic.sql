-- Snowflake's vector distance must equal the same distance worked out step by step from the six numbers.
-- Snowflake allows itself a small rounding error, so tiny differences are fine.

with spread as (
    select
        stddev(at_anchor) as at_anchor,
        stddev(drifting_near) as drifting_near,
        stddev(drifting_far) as drifting_far,
        stddev(docked) as docked,
        stddev(moving_near) as moving_near,
        stddev(moving_far) as moving_far
    from {{ ref('fct_day_profile') }}
),

checked as (
    select
        matches.day,
        matches.similar_day,
        matches.distance,
        sqrt(
            power((a.at_anchor - b.at_anchor) / spread.at_anchor, 2)
            + power((a.drifting_near - b.drifting_near) / spread.drifting_near, 2)
            + power((a.drifting_far - b.drifting_far) / spread.drifting_far, 2)
            + power((a.docked - b.docked) / spread.docked, 2)
            + power((a.moving_near - b.moving_near) / spread.moving_near, 2)
            + power((a.moving_far - b.moving_far) / spread.moving_far, 2)
        ) as plain_distance
    from {{ ref('fct_similar_days') }} as matches
    join {{ ref('fct_day_profile') }} as a on a.day = matches.day
    join {{ ref('fct_day_profile') }} as b on b.day = matches.similar_day
    cross join spread
)

select *
from checked
where abs(distance - plain_distance) > 0.001
