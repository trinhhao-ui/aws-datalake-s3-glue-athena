-- ============================================================================
-- TUẦN 4: BỘ KIỂM THỬ TỔNG THỂ 31 NGÀY (3,475,204 DÒNG) TRÊN ATHENA
-- Chạy tự động (tái sử dụng script Tuần 2):
--   python scripts/benchmark_athena_week2.py \
--     --sql-file sql/03_week4_e2e_31days.sql \
--     --output-csv evidence/week4/benchmark_results_31days.csv
-- Điều kiện: Đã chạy sql/03a_week4_sync_uncompressed_31days.sql (1 lần) để cả
--            3 lớp (CSV, Parquet NONE, Parquet SNAPPY) đều đủ 31 ngày.
-- ============================================================================

-- [NAME: Q00a_csv_full_scan_31d]
SELECT
    COUNT(*) AS total_trips,
    ROUND(SUM(TRY_CAST(total_amount AS DOUBLE)), 2) AS total_revenue,
    ROUND(AVG(TRY_CAST(trip_distance AS DOUBLE)), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips;

-- [NAME: Q00b_parquet_uncomp_full_scan_31d]
SELECT
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(trip_distance), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed;

-- [NAME: Q00c_parquet_snappy_full_scan_31d]
SELECT
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(trip_distance), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips_parquet_snappy;

-- [NAME: Q00d_csv_partition_1day_31d]
SELECT
    dt,
    COUNT(*) AS total_trips,
    ROUND(SUM(TRY_CAST(total_amount AS DOUBLE)), 2) AS total_revenue,
    ROUND(AVG(TRY_CAST(trip_distance AS DOUBLE)), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips
WHERE dt = '2025-01-31'
GROUP BY dt;

-- [NAME: Q00e_parquet_uncomp_partition_1day_31d]
SELECT
    dt,
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(trip_distance), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed
WHERE dt = '2025-01-31'
GROUP BY dt;

-- [NAME: Q00f_parquet_snappy_partition_1day_31d]
SELECT
    dt,
    COUNT(*) AS total_trips,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(trip_distance), 2) AS avg_distance
FROM datalake_nyc_taxi_db.trips_parquet_snappy
WHERE dt = '2025-01-31'
GROUP BY dt;

-- [NAME: Q01_daily_kpi_trend_31d]
SELECT
    dt,
    COUNT(*) AS trips,
    SUM(COALESCE(passenger_count, 0)) AS total_passengers,
    ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
    ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
    ROUND(SUM(total_amount), 2) AS total_revenue_usd
FROM datalake_nyc_taxi_db.trips_parquet_snappy
GROUP BY dt
ORDER BY dt;

-- [NAME: Q02_peak_hours_analysis_31d]
SELECT
    HOUR(tpep_pickup_datetime) AS pickup_hour,
    COUNT(*) AS trips,
    ROUND(AVG(trip_distance), 2) AS avg_distance,
    ROUND(AVG(total_amount), 2) AS avg_total_usd,
    ROUND(AVG(DATE_DIFF('second', tpep_pickup_datetime, tpep_dropoff_datetime)) / 60.0, 2) AS avg_duration_min
FROM datalake_nyc_taxi_db.trips_parquet_snappy
WHERE tpep_pickup_datetime IS NOT NULL
  AND tpep_dropoff_datetime >= tpep_pickup_datetime
GROUP BY HOUR(tpep_pickup_datetime)
ORDER BY pickup_hour;

-- [NAME: Q03_top10_pickup_zones_join_31d]
SELECT
    z.borough,
    z.zone,
    COUNT(*) AS pickup_trips,
    ROUND(SUM(t.total_amount), 2) AS total_revenue_usd,
    ROUND(AVG(t.tip_amount), 2) AS avg_tip_usd
FROM datalake_nyc_taxi_db.trips_parquet_snappy t
JOIN datalake_nyc_taxi_db.zones z
  ON t.pulocationid = TRY_CAST(z.locationid AS BIGINT)
GROUP BY z.borough, z.zone
ORDER BY pickup_trips DESC
LIMIT 10;

-- [NAME: Q04_top10_od_routes_join_31d]
SELECT
    pu.borough AS pickup_borough,
    pu.zone AS pickup_zone,
    dz.borough AS dropoff_borough,
    dz.zone AS dropoff_zone,
    COUNT(*) AS route_trips,
    ROUND(AVG(t.trip_distance), 2) AS avg_distance,
    ROUND(AVG(t.total_amount), 2) AS avg_total_usd
FROM datalake_nyc_taxi_db.trips_parquet_snappy t
JOIN datalake_nyc_taxi_db.zones pu
  ON t.pulocationid = TRY_CAST(pu.locationid AS BIGINT)
JOIN datalake_nyc_taxi_db.zones dz
  ON t.dolocationid = TRY_CAST(dz.locationid AS BIGINT)
GROUP BY pu.borough, pu.zone, dz.borough, dz.zone
ORDER BY route_trips DESC
LIMIT 10;

-- [NAME: Q05_borough_revenue_share_window_31d]
WITH borough_stats AS (
    SELECT
        COALESCE(z.borough, 'Unknown') AS borough,
        COUNT(*) AS trips,
        ROUND(SUM(t.total_amount), 2) AS revenue_usd
    FROM datalake_nyc_taxi_db.trips_parquet_snappy t
    LEFT JOIN datalake_nyc_taxi_db.zones z
      ON t.pulocationid = TRY_CAST(z.locationid AS BIGINT)
    GROUP BY COALESCE(z.borough, 'Unknown')
)
SELECT
    borough,
    trips,
    revenue_usd,
    ROUND(100.0 * revenue_usd / SUM(revenue_usd) OVER (), 2) AS revenue_share_pct,
    RANK() OVER (ORDER BY revenue_usd DESC) AS revenue_rank
FROM borough_stats
ORDER BY revenue_rank;

-- [NAME: Q06_rolling_7day_trips_window_31d]
WITH daily AS (
    SELECT
        dt,
        COUNT(*) AS daily_trips,
        ROUND(SUM(total_amount), 2) AS daily_revenue
    FROM datalake_nyc_taxi_db.trips_parquet_snappy
    GROUP BY dt
)
SELECT
    dt,
    daily_trips,
    daily_revenue,
    ROUND(AVG(daily_trips) OVER (ORDER BY dt ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 0) AS rolling_7d_avg_trips,
    SUM(daily_revenue) OVER (ORDER BY dt) AS cumulative_revenue_usd
FROM daily
ORDER BY dt;

-- [NAME: Q07_payment_type_and_tip_ratio_31d]
SELECT
    payment_type,
    CASE payment_type
        WHEN 1 THEN 'Credit card'
        WHEN 2 THEN 'Cash'
        WHEN 3 THEN 'No charge'
        WHEN 4 THEN 'Dispute'
        WHEN 0 THEN 'Flex Fare'
        ELSE 'Other/Unknown'
    END AS payment_label,
    COUNT(*) AS trips,
    ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
    ROUND(AVG(tip_amount), 2) AS avg_tip_usd,
    ROUND(100.0 * AVG(CASE WHEN fare_amount > 0 THEN tip_amount / fare_amount END), 2) AS avg_tip_pct
FROM datalake_nyc_taxi_db.trips_parquet_snappy
GROUP BY payment_type
ORDER BY trips DESC;

-- [NAME: Q08_weekday_vs_weekend_cte_31d]
WITH tagged AS (
    SELECT
        CASE
            WHEN DAY_OF_WEEK(tpep_pickup_datetime) IN (6, 7) THEN 'Weekend'
            ELSE 'Weekday'
        END AS day_group,
        dt,
        trip_distance,
        total_amount,
        tip_amount
    FROM datalake_nyc_taxi_db.trips_parquet_snappy
    WHERE tpep_pickup_datetime IS NOT NULL
)
SELECT
    day_group,
    COUNT(DISTINCT dt) AS num_days,
    COUNT(*) AS total_trips,
    ROUND(COUNT(*) * 1.0 / COUNT(DISTINCT dt), 0) AS avg_trips_per_day,
    ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
    ROUND(AVG(total_amount), 2) AS avg_total_usd,
    ROUND(AVG(tip_amount), 2) AS avg_tip_usd
FROM tagged
GROUP BY day_group
ORDER BY avg_trips_per_day DESC;

-- [NAME: Q09_airport_trips_partition_pruning_31d]
SELECT
    z.zone AS pickup_zone,
    COUNT(*) AS trips,
    ROUND(AVG(t.trip_distance), 2) AS avg_distance,
    ROUND(AVG(t.airport_fee), 2) AS avg_airport_fee,
    ROUND(SUM(t.total_amount), 2) AS total_revenue_usd
FROM datalake_nyc_taxi_db.trips_parquet_snappy t
JOIN datalake_nyc_taxi_db.zones z
  ON t.pulocationid = TRY_CAST(z.locationid AS BIGINT)
WHERE t.dt BETWEEN '2025-01-25' AND '2025-01-31'
  AND (t.airport_fee > 0 OR z.zone LIKE '%Airport%')
GROUP BY z.zone
ORDER BY trips DESC;

-- [NAME: Q10_vendor_daily_rank_and_anomalies_31d]
WITH vendor_daily AS (
    SELECT
        dt,
        vendorid,
        COUNT(*) AS trips,
        ROUND(SUM(total_amount), 2) AS revenue_usd,
        SUM(CASE WHEN fare_amount < 0 OR trip_distance <= 0 OR tpep_dropoff_datetime < tpep_pickup_datetime THEN 1 ELSE 0 END) AS anomaly_rows
    FROM datalake_nyc_taxi_db.trips_parquet_snappy
    WHERE dt BETWEEN '2025-01-20' AND '2025-01-31'
    GROUP BY dt, vendorid
)
SELECT
    dt,
    vendorid,
    trips,
    revenue_usd,
    anomaly_rows,
    DENSE_RANK() OVER (PARTITION BY dt ORDER BY revenue_usd DESC) AS daily_vendor_rank
FROM vendor_daily
ORDER BY dt, daily_vendor_rank;

-- [NAME: Q11_e2e_31day_row_reconciliation]
SELECT 'raw_csv' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips
UNION ALL
SELECT 'parquet_uncompressed' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed
UNION ALL
SELECT 'parquet_snappy' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_snappy;
