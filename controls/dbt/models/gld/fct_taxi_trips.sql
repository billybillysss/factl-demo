{{ config(database='LH_DP', schema='gld') }}

select
    trip_row_id,
    pickup_at,
    dropoff_at,
    trip_date,
    pickup_location_id,
    dropoff_location_id,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    payment_type,
    pickup_borough,
    pickup_zone,
    pickup_service_zone,
    dropoff_borough,
    dropoff_zone,
    dropoff_service_zone,
    weather_station_id,
    avg_temp_c,
    min_temp_c,
    max_temp_c,
    precip_mm,
    snowfall_mm,
    weather_condition_bucket
from {{ ref('int_trip_daily_weather') }}
