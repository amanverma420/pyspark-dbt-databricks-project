SELECT
    start_location,
    COUNT(trip_id) AS total_trips,
    SUM(CASE WHEN trip_status = 'Completed' THEN 1 ELSE 0 END) AS completed_trips,
    ROUND(SUM(fare_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(SUM(distance_km), 2) AS total_distance_km,
    SUM(CASE WHEN online_payment_status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_online_payments
FROM {{ ref('fact_trips') }}
GROUP BY start_location
