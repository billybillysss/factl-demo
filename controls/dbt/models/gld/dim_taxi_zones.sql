{{ config(database='LH_DP', schema='gld') }}

select
    location_id,
    borough,
    zone,
    service_zone
from {{ ref('slv_tlc__zones') }}
