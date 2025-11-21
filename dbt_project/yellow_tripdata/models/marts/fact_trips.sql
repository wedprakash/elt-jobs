with trips as (
    select * from {{ ref('stg_yellow_tripdata') }}
)

select
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance_km,
    duration_minutes,
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount,
    payment_type,
    pickup_location_id,
    dropoff_location_id,

    -- derived metrics
    case when duration_minutes > 0 then trip_distance_km / (duration_minutes/60.0) end as avg_speed_kmph,
    case when fare_amount > 0 then tip_amount / fare_amount end as tip_ratio

from trips
