-- One row per zone. The outlines come from zones/zones.geojson, the same file Spark uses.

select
    zone_name,
    case zone_name when 'harbor' then 'docked' when 'anchorage' then 'waiting' end as state_when_stopped,
    boundary_geojson
from {{ source('raw', 'zones') }}
