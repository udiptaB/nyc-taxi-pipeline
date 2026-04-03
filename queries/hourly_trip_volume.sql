-- Rush hour pattern — trips by hour across both vendors
SELECT
    pickup_hour,
    SUM(total_trips)          AS total_trips,
    ROUND(AVG(avg_fare), 2)   AS avg_fare,
    ROUND(AVG(avg_duration_min), 2) AS avg_duration
FROM nyc_taxi_db.hourly_trip_volume
WHERE yr = '2024' AND mon = '01'
GROUP BY pickup_hour
ORDER BY pickup_hour;