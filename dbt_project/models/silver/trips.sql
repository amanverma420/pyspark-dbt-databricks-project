{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy='merge'
    )
}}

WITH source_trips AS (
    SELECT
        trip_id,
        driver_id,
        customer_id,
        vehicle_id,
        trip_start_time,
        trip_end_time,
        start_location,
        end_location,
        CAST(distance_km AS DOUBLE) AS distance_km,
        CAST(fare_amount AS DOUBLE) AS fare_amount,
        payment_method,
        trip_status,
        last_updated_timestamp
    FROM {{ source('bronze', 'trips') }}
    {% if is_incremental() %}
    WHERE last_updated_timestamp > (
        SELECT COALESCE(MAX(last_updated_timestamp), TIMESTAMP('1900-01-01 00:00:00'))
        FROM {{ this }}
    )
    {% endif %}
),

deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY trip_id
            ORDER BY last_updated_timestamp DESC
        ) AS rn
    FROM source_trips
)

SELECT
    trip_id,
    driver_id,
    customer_id,
    vehicle_id,
    trip_start_time,
    trip_end_time,
    CAST(trip_start_time AS DATE) AS trip_date,
    start_location,
    end_location,
    distance_km,
    fare_amount,
    ROUND((UNIX_TIMESTAMP(trip_end_time) - UNIX_TIMESTAMP(trip_start_time)) / 60.0, 2) AS trip_duration_minutes,
    payment_method,
    trip_status,
    last_updated_timestamp,
    CURRENT_TIMESTAMP() AS process_timestamp
FROM deduped
WHERE rn = 1
