-- Vendor 1 vs 2 across all payment types
SELECT
    VendorID,
    SUM(total_trips)           AS total_trips,
    ROUND(AVG(avg_fare), 2)    AS avg_fare,
    ROUND(AVG(tip_rate_pct),2) AS avg_tip_rate_pct,
    ROUND(AVG(avg_distance),2) AS avg_distance,
    SUM(total_revenue)         AS total_revenue
FROM nyc_taxi_db.vendor_comparison
WHERE yr = '2024' AND mon = '01'
GROUP BY VendorID
ORDER BY VendorID;