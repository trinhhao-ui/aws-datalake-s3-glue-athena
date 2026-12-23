-- ============================================================================
-- TUẦN 3: NẠP TĂNG TRƯỞNG 2 NGÀY HOLDOUT & KIỂM TRA CHẤT LƯỢNG DỮ LIỆU (DQ)
-- Database : datalake_nyc_taxi_db
-- Workgroup: datalake-analytics-wg (EnforceWorkGroupConfiguration=true, 1 GiB limit, SSE-KMS)
-- Điều kiện: Đã upload dt=2025-01-30 và dt=2025-01-31 lên raw/trips/ và Lambda
--            đã kích hoạt Glue Crawler nyc-taxi-raw-crawler chạy Completed.
-- ============================================================================

-- 1. Kiểm tra 2 phân vùng mới đã xuất hiện trong bảng raw sau khi Crawler chạy tự động
SHOW PARTITIONS datalake_nyc_taxi_db.trips;

SELECT dt, COUNT(*) AS raw_rows
FROM datalake_nyc_taxi_db.trips
WHERE dt IN ('2025-01-30', '2025-01-31')
GROUP BY dt
ORDER BY dt;

-- 2. Nạp tăng trưởng 2 ngày mới vào trips_parquet_snappy (kỳ vọng +266,845 dòng)
--    Lưu ý: Chỉ chạy 1 lần để tránh nhân đôi dữ liệu trong partition dt=2025-01-30, 31.
INSERT INTO datalake_nyc_taxi_db.trips_parquet_snappy
SELECT
    TRY_CAST(vendorid AS BIGINT),
    TRY_CAST(tpep_pickup_datetime AS TIMESTAMP),
    TRY_CAST(tpep_dropoff_datetime AS TIMESTAMP),
    TRY_CAST(passenger_count AS BIGINT),
    TRY_CAST(trip_distance AS DOUBLE),
    TRY_CAST(ratecodeid AS BIGINT),
    CAST(store_and_fwd_flag AS VARCHAR),
    TRY_CAST(pulocationid AS BIGINT),
    TRY_CAST(dolocationid AS BIGINT),
    TRY_CAST(payment_type AS BIGINT),
    TRY_CAST(fare_amount AS DOUBLE),
    TRY_CAST(extra AS DOUBLE),
    TRY_CAST(mta_tax AS DOUBLE),
    TRY_CAST(tip_amount AS DOUBLE),
    TRY_CAST(tolls_amount AS DOUBLE),
    TRY_CAST(improvement_surcharge AS DOUBLE),
    TRY_CAST(total_amount AS DOUBLE),
    TRY_CAST(congestion_surcharge AS DOUBLE),
    TRY_CAST(airport_fee AS DOUBLE),
    TRY_CAST(cbd_congestion_fee AS DOUBLE),
    CAST(dt AS VARCHAR)
FROM datalake_nyc_taxi_db.trips
WHERE dt IN ('2025-01-30', '2025-01-31');

-- 3. Đối chiếu tổng số dòng & số ngày sau nạp tăng trưởng (kỳ vọng: 3,475,204 dòng / 31 ngày)
SELECT 'raw_csv' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips
UNION ALL
SELECT 'parquet_snappy' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_snappy;

-- 4. Kiểm tra chất lượng dữ liệu (Data Quality checks) đối chiếu với Glue DQDL
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT dt) AS distinct_days,
    SUM(CASE WHEN tpep_pickup_datetime IS NULL THEN 1 ELSE 0 END) AS null_pickup_ts,
    SUM(CASE WHEN tpep_dropoff_datetime IS NULL THEN 1 ELSE 0 END) AS null_dropoff_ts,
    SUM(CASE WHEN pulocationid IS NULL OR dolocationid IS NULL THEN 1 ELSE 0 END) AS null_location_id,
    SUM(CASE WHEN trip_distance <= 0 THEN 1 ELSE 0 END) AS non_positive_distance,
    SUM(CASE WHEN fare_amount < 0 THEN 1 ELSE 0 END) AS negative_fare,
    SUM(CASE WHEN total_amount < 0 THEN 1 ELSE 0 END) AS negative_total,
    SUM(CASE WHEN passenger_count <= 0 THEN 1 ELSE 0 END) AS non_positive_passenger,
    SUM(CASE WHEN tpep_dropoff_datetime < tpep_pickup_datetime THEN 1 ELSE 0 END) AS dropoff_before_pickup
FROM datalake_nyc_taxi_db.trips_parquet_snappy;

-- 5. Kiểm tra riêng các dòng bất thường ngày 20/01 (nối tiếp phát hiện từ Q10 Tuần 2)
SELECT
    dt,
    COUNT(*) AS total_rows,
    SUM(CASE WHEN fare_amount < 0 OR total_amount < 0 OR trip_distance <= 0 THEN 1 ELSE 0 END) AS anomaly_rows
FROM datalake_nyc_taxi_db.trips_parquet_snappy
WHERE dt IN ('2025-01-20', '2025-01-30', '2025-01-31')
GROUP BY dt
ORDER BY dt;
