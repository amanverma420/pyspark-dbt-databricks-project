WITH trips AS (
    SELECT * FROM {{ ref('trips') }}
),

payments_agg AS (
    SELECT
        trip_id,
        MAX(payment_status) AS payment_status,
        MAX(online_payment_status) AS online_payment_status,
        ROUND(SUM(CAST(amount AS DOUBLE)), 2) AS paid_amount
    FROM {{ source('silver', 'payments') }}
    GROUP BY trip_id
)

SELECT
    t.trip_id,
    t.customer_id,
    t.driver_id,
    t.vehicle_id,
    t.trip_date,
    t.trip_start_time,
    t.trip_end_time,
    t.start_location,
    t.end_location,
    t.distance_km,
    t.fare_amount,
    t.trip_duration_minutes,
    {{ safe_divide('t.fare_amount', 't.distance_km') }} AS fare_per_km,
    t.payment_method,
    COALESCE(p.payment_status, 'Unknown') AS payment_status,
    COALESCE(p.online_payment_status, 'NOT_APPLICABLE') AS online_payment_status,
    COALESCE(p.paid_amount, 0.0) AS paid_amount,
    t.trip_status,
    t.last_updated_timestamp
FROM trips t
LEFT JOIN payments_agg p
    ON t.trip_id = p.trip_id
