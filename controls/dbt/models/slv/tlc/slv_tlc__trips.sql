with source as (
    select *
    from {{ source('bronze_tlc', 'raw_tlc_yellow_trips') }}
),
renamed as (
    select
        md5(
            concat_ws(
                '|',
                cast(tpep_pickup_datetime as string),
                cast(tpep_dropoff_datetime as string),
                cast(pulocationid as string),
                cast(dolocationid as string),
                cast(passenger_count as string),
                cast(trip_distance as string),
                cast(fare_amount as string),
                cast(tip_amount as string),
                cast(total_amount as string),
                cast(payment_type as string)
            )
        ) as trip_row_id,
        cast(tpep_pickup_datetime as timestamp) as pickup_at,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_at,
        cast(date(tpep_pickup_datetime) as date) as trip_date,
        cast(pulocationid as int) as pickup_location_id,
        cast(dolocationid as int) as dropoff_location_id,
        cast(passenger_count as int) as passenger_count,
        cast(trip_distance as double) as trip_distance,
        cast(fare_amount as double) as fare_amount,
        cast(tip_amount as double) as tip_amount,
        cast(total_amount as double) as total_amount,
        cast(payment_type as int) as payment_type,
        _ingested_at,
        _source_file,
        _batch_id
    from source
),
valid as (
    select *
    from renamed
    where pickup_at is not null
      and dropoff_at is not null
      and trip_distance >= 0
      and total_amount >= 0
),
deduplicated as (
    select
        *,
        row_number() over (
            partition by trip_row_id
            order by _source_file, _batch_id, _ingested_at
        ) as duplicate_rank
    from valid
)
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
    _ingested_at,
    _source_file,
    _batch_id
from deduplicated
where duplicate_rank = 1
