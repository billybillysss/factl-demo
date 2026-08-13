with source as (
    select *
    from {{ source('bronze_tlc', 'ref_taxi_zone_lookup') }}
)
select
    cast(locationid as int) as location_id,
    borough,
    zone,
    service_zone
from source
