-- Top 10 pickup zones by total revenue in January 2024
SELECT
    pickup_date,
    PULocationID,
    total_trips,
    total_revenue,
    avg_fare,
    tip_pct
FROM nyc_taxi_db.daily_revenue_by_zone
WHERE yr = '2024' AND mon = '01'
ORDER BY total_revenue DESC
LIMIT 10;