SELECT
    d.driver_id,
    d.full_name AS driver_name,
    d.city AS driver_city,
    d.driver_rating,
    COUNT(f.trip_id) AS total_trips,
    SUM(CASE WHEN f.trip_status = 'Completed' THEN 1 ELSE 0 END) AS completed_trips,
    SUM(CASE WHEN f.trip_status = 'Cancelled' THEN 1 ELSE 0 END) AS cancelled_trips,
    ROUND(COALESCE(SUM(f.fare_amount), 0.0), 2) AS total_fare_amount,
    ROUND(COALESCE(SUM(f.distance_km), 0.0), 2) AS total_distance_km,
    ROUND(AVG(f.trip_duration_minutes), 2) AS avg_trip_duration_minutes
FROM {{ source('silver', 'drivers') }} d
LEFT JOIN {{ ref('fact_trips') }} f
    ON d.driver_id = f.driver_id
GROUP BY
    d.driver_id,
    d.full_name,
    d.city,
    d.driver_rating
