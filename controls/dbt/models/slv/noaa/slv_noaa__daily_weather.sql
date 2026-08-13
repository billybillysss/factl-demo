with source as (
    select *
    from {{ source('bronze_noaa', 'raw_noaa_daily_weather') }}
)
select
    cast(DATE as date) as observation_date,
    _station_id as station_id,
    (cast(TMIN as double) + cast(TMAX as double)) / 20.0 as avg_temp_c,
    cast(TMIN as double) / 10.0 as min_temp_c,
    cast(TMAX as double) / 10.0 as max_temp_c,
    cast(PRCP as double) / 10.0 as precip_mm,
    cast(SNOW as double) as snowfall_mm,
    case
        when cast(PRCP as double) / 10.0 > 0 then 'wet'
        when cast(SNOW as double) > 0 then 'snow'
        else 'dry'
    end as weather_condition_bucket,
    _ingested_at,
    _source_file,
    _batch_id
from source
where cast(DATE as date) is not null
