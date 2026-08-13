with trips as (
    select * from {{ ref('int_trip_zone_enriched') }}
),
weather as (
    select * from {{ ref('slv_noaa__daily_weather') }}
)
select
    trips.*,
    weather.station_id as weather_station_id,
    weather.avg_temp_c,
    weather.min_temp_c,
    weather.max_temp_c,
    weather.precip_mm,
    weather.snowfall_mm,
    weather.weather_condition_bucket
from trips
left join weather
    on trips.trip_date = weather.observation_date
