-- Every day has exactly three matches, and none of them is from the days around it.

select days.day, count(matches.similar_day) as matches
from {{ ref('fct_day_profile') }} as days
left join {{ ref('fct_similar_days') }} as matches
    on matches.day = days.day
    and abs(datediff('day', matches.day, matches.similar_day)) > {{ var('days_too_close') }}
group by days.day
having count(matches.similar_day) <> 3
