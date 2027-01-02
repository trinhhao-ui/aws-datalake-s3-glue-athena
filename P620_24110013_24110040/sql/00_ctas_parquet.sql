-- ============================================================================
-- TUẦN 2: KIỂM TRA BẢNG RAW & CHUYỂN ĐỔI PARQUET TRÊN ATHENA (ENGINE V3)
-- Database : datalake_nyc_taxi_db
-- Workgroup: datalake-analytics-wg (EnforceWorkGroupConfiguration=true, 1 GiB limit, SSE-KMS)
-- Ghi chú  : Do Workgroup bật EnforceWorkGroupConfiguration=true, Athena chặn
--            CTAS có external_location (để tránh ghi nhầm vào athena-results/
--            bị Lifecycle xóa sau 14 ngày). Do đó dùng CREATE EXTERNAL TABLE
--            trỏ vào processed/ kết hợp INSERT INTO (vẫn giữ nguyên khóa 1 GB).
-- ============================================================================

-- 1. Kiểm tra metadata bảng raw do Glue Crawler tạo
SHOW TABLES IN datalake_nyc_taxi_db;

SHOW PARTITIONS datalake_nyc_taxi_db.trips;

SELECT COUNT(*) AS raw_trips_rows, COUNT(DISTINCT dt) AS raw_days
FROM datalake_nyc_taxi_db.trips;

SELECT *
FROM datalake_nyc_taxi_db.zones
LIMIT 10;

-- 2. Tạo bảng & nạp Parquet KHÔNG NÉN tại processed/parquet_uncompressed/
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_nyc_taxi_db.trips_parquet_uncompressed (
    vendorid BIGINT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count BIGINT,
    trip_distance DOUBLE,
    ratecodeid BIGINT,
    store_and_fwd_flag STRING,
    pulocationid BIGINT,
    dolocationid BIGINT,
    payment_type BIGINT,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount DOUBLE,
    congestion_surcharge DOUBLE,
    airport_fee DOUBLE,
    cbd_congestion_fee DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION 's3://datalake-nyc-taxi-24110013-us-east-1/processed/parquet_uncompressed/'
TBLPROPERTIES ('parquet.compression'='NONE');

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
FROM datalake_nyc_taxi_db.trips;

-- 3. Tạo bảng & nạp Parquet NÉN SNAPPY tại processed/parquet_snappy/
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_nyc_taxi_db.trips_parquet_snappy (
    vendorid BIGINT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count BIGINT,
    trip_distance DOUBLE,
    ratecodeid BIGINT,
    store_and_fwd_flag STRING,
    pulocationid BIGINT,
    dolocationid BIGINT,
    payment_type BIGINT,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount DOUBLE,
    congestion_surcharge DOUBLE,
    airport_fee DOUBLE,
    cbd_congestion_fee DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION 's3://datalake-nyc-taxi-24110013-us-east-1/processed/parquet_snappy/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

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
FROM datalake_nyc_taxi_db.trips;

-- 4. Đối chiếu số dòng & số phân vùng sau chuyển đổi (kỳ vọng: 3,208,359 dòng / 29 ngày)
SELECT 'raw_csv' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips
UNION ALL
SELECT 'parquet_uncompressed' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_uncompressed
UNION ALL
SELECT 'parquet_snappy' AS layer, COUNT(*) AS row_count, COUNT(DISTINCT dt) AS day_count
FROM datalake_nyc_taxi_db.trips_parquet_snappy;

SHOW PARTITIONS datalake_nyc_taxi_db.trips_parquet_snappy;
