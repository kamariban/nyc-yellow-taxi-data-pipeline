-- 1. average-fare-by-borough
SELECT pickup_borough, AVG(fare_amount) AS avg_fare_amount
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_borough
ORDER BY avg_fare_amount DESC;

-- 2. revenue-by-pickup-zone
SELECT pickup_zone, CAST(ROUND(SUM(total_amount), 2) AS DECIMAL(20,2)) AS revenue
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_zone
ORDER BY revenue DESC;

-- 3. average-tip-by-pickup-borough
SELECT pickup_borough, AVG(CAST(tip_amount AS DECIMAL)) AS avg_tip_amount
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_borough
ORDER BY avg_tip_amount DESC;

-- 4. busiest-pickup-hours
SELECT pickup_hour, COUNT(*) AS pickup_hour_count
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_hour
ORDER BY pickup_hour_count DESC;

-- 5. trips-by-pickup-zone
SELECT pickup_zone ,COUNT(*) AS total_trips
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_zone;

-- 6. trips-by-day-of-week
SELECT 	pickup_day, COUNT(*) AS trips_day_count
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_day
ORDER BY trips_day_count DESC;

-- 7. payment-type-split
SELECT payment_type_code, COUNT(payment_type_code) AS payment_type_count
FROM "taxi-db"."yellow_taxi"
GROUP BY payment_type_code
ORDER BY payment_type_count DESC;

-- 8. average-trip-duration-minutes
SELECT pickup_borough, ROUND(AVG(trip_duration_minutes),2) as avg_trip_duration_minutes
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_borough
ORDER BY avg_trip_duration_minutes DESC;

-- 9. revenue-by-hour
SELECT pickup_hour, CAST(ROUND(SUM(total_amount), 2) AS DECIMAL(20,2)) AS hourly_revenue
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_hour
ORDER BY hourly_revenue DESC;

-- 10. most-popular-routes
SELECT pickup_zone, dropoff_zone, COUNT(*) AS routes
FROM "taxi-db"."yellow_taxi"
GROUP BY pickup_zone, dropoff_zone
ORDER BY routes DESC;


