-- ============================================================================
-- TUẦN 4 (BƯỚC 0 - CHẠY 1 LẦN DUY NHẤT TRƯỚC KHI BENCHMARK 31 NGÀY)
-- Mục đích : Nạp nốt 2 ngày holdout (2025-01-30, 2025-01-31) vào bảng
--            trips_parquet_uncompressed để cả 3 lớp (raw CSV, Parquet NONE,
--            Parquet SNAPPY) đều có đúng 3,475,204 dòng / 31 ngày khi chạy
--            kiểm thử tổng thể 31 ngày.
-- Database : datalake_nyc_taxi_db
-- Workgroup: datalake-analytics-wg (EnforceWorkGroupConfiguration=true, 1 GiB)
-- ============================================================================

-- Kiểm tra trước khi nạp (kỳ vọng trips_parquet_uncompressed đang ở 29 ngày / 3,208,359 dòng)
SELECT 'parquet_uncompressed_before' AS check_step, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed;

-- Chỉ chạy lệnh INSERT INTO này MỘT LẦN nếu kết quả trên là 29 ngày (chưa có 2025-01-30, 2025-01-31)
INSERT INTO datalake_nyc_taxi_db.trips_parquet_uncompressed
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

-- Đối chiếu cả 3 lớp sau nạp (kỳ vọng 100% khớp: 3,475,204 dòng / 31 ngày)
SELECT 'raw_csv' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips
UNION ALL
SELECT 'parquet_uncompressed' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed
UNION ALL
SELECT 'parquet_snappy' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_snappy;
