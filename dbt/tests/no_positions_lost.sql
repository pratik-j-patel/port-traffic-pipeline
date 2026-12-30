-- Staging must hold every raw position except the bad ones: no more, no fewer.

with counts as (
    select
        (select count(*) from {{ source('raw', 'positions') }}) as raw_rows,
        (select count(*) from {{ source('raw', 'bad_positions') }}) as bad_rows,
        (select count(*) from {{ ref('stg_positions') }}) as staging_rows
)

select *
from counts
where staging_rows <> raw_rows - bad_rows
