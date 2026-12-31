-- For every day, the three other days that looked most like it.

with pairs as (
    -- Every day next to every other day. The distance is small when their six numbers are alike.
    select
        days.day,
        others.day as similar_day,
        vector_l2_distance(days.day_vector, others.day_vector) as distance
    from {{ ref('fct_day_profile') }} as days
    join {{ ref('fct_day_profile') }} as others on others.day <> days.day
),

compared as (
    select
        *,
        -- 0.98 means: more alike than 98% of all pairs of days.
        1 - percent_rank() over (order by distance) as closer_than
    from pairs
),

candidates as (
    -- Yesterday always looks like today, so the days around it do not count. And keep only the best
    -- day of each calendar week, or all three answers could come from one stretch of days.
    select *
    from compared
    where abs(datediff('day', day, similar_day)) > {{ var('days_too_close') }}
    qualify row_number() over (
        partition by day, date_trunc('week', similar_day)
        order by distance, similar_day
    ) = 1
)

select
    day,
    row_number() over (partition by day order by distance, similar_day) as match_number,
    similar_day,
    distance,
    closer_than
from candidates
qualify match_number <= 3
