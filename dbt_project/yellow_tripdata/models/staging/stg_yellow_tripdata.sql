with source as (
    select * from {{ source('raw', 'yellow_taxi') }}
)

select
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance,
    trip_distance_km,
    duration_minutes,
    rate_code as rate_code_id,
    store_and_fwd_flag,
    pickup_location_id,
    dropoff_location_id,
    payment_type,
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount
from source
where pickup_datetime is not null
  and dropoff_datetime is not null
