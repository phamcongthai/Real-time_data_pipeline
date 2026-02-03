-- ====================================================================
-- TRINO EXTERNAL TABLES - Schema chính xác với Spark Parquet files
-- ====================================================================
-- QUAN TRỌNG: Partition columns PHẢI có trong schema definition
-- Spark tự động thêm partition columns, nhưng Trino cần khai báo rõ
-- ====================================================================

-- 1. DIM_DATE - Partitioned by (year, month)
-- Spark: .partitionBy("year", "month") - line 68 spark_gold.py
CREATE TABLE IF NOT EXISTS hive.default.dim_date (
    date_id INTEGER,
    date DATE,
    day INTEGER,
    year INTEGER,    -- Partition column (phải khai báo)
    month INTEGER    -- Partition column (phải khai báo)
)
WITH (
    external_location = 'gs://user-events-datalake/gold/dim_date',
    format = 'PARQUET',
    partitioned_by = ARRAY['year', 'month']
);

-- 2. DIM_EVENT - Không partition
CREATE TABLE IF NOT EXISTS hive.default.dim_event (
    event_id BIGINT,
    event_type VARCHAR
)
WITH (
    external_location = 'gs://user-events-datalake/gold/dim_event',
    format = 'PARQUET'
);

-- 3. FACT_USER_EVENT - Partitioned by (date_id)
-- Spark: .partitionBy("date_id") - line 121 spark_gold.py
CREATE TABLE IF NOT EXISTS hive.default.fact_user_event (
    user_id VARCHAR,
    event_id BIGINT,
    event_time TIMESTAMP(6),
    created_at TIMESTAMP(6),
    date_id INTEGER    -- Partition column (phải khai báo)
)
WITH (
    external_location = 'gs://user-events-datalake/gold/fact_user_event',
    format = 'PARQUET',
    partitioned_by = ARRAY['date_id']
);

-- ====================================================================
-- SYNC PARTITIONS (Sau khi tạo tables)
-- ====================================================================
-- Trino cần discover partitions từ GCS
CALL hive.system.sync_partition_metadata('default', 'dim_date', 'FULL');
CALL hive.system.sync_partition_metadata('default', 'fact_user_event', 'FULL');

-- ====================================================================
-- VERIFICATION
-- ====================================================================
SHOW TABLES IN hive.default;

-- Check structures
DESCRIBE hive.default.dim_date;
DESCRIBE hive.default.dim_event;
DESCRIBE hive.default.fact_user_event;

-- Show partitions
SHOW PARTITIONS FROM hive.default.dim_date;
SHOW PARTITIONS FROM hive.default.fact_user_event;

-- Count records
SELECT COUNT(*) as total_dates FROM hive.default.dim_date;
SELECT COUNT(*) as total_events FROM hive.default.dim_event;
SELECT COUNT(*) as total_facts FROM hive.default.fact_user_event;

-- Sample data
SELECT * FROM hive.default.dim_date LIMIT 10;
SELECT * FROM hive.default.dim_event LIMIT 10;
SELECT * FROM hive.default.fact_user_event LIMIT 10;

-- ====================================================================
-- BONUS: SILVER TABLE
-- ====================================================================
-- Sp Spark Silver: .partitionBy("p_year", "p_month", "p_day") - line 81
CREATE TABLE IF NOT EXISTS hive.default.user_events_silver (
    topic VARCHAR,
    partition INTEGER,
    offset BIGINT,
    user_id VARCHAR,
    event_type VARCHAR,
    event_time TIMESTAMP(6),
    ingest_time TIMESTAMP(6),
    p_year INTEGER,      -- Partition column
    p_month INTEGER,     -- Partition column
    p_day INTEGER        -- Partition column
)
WITH (
    external_location = 'gs://user-events-datalake/silver/user_events',
    format = 'PARQUET',
    partitioned_by = ARRAY['p_year', 'p_month', 'p_day']
);

CALL hive.system.sync_partition_metadata('default', 'user_events_silver', 'FULL');

-- Query Silver
SELECT p_year, p_month, p_day, COUNT(*) as event_count 
FROM hive.default.user_events_silver 
GROUP BY p_year, p_month, p_day
ORDER BY p_year DESC, p_month DESC, p_day DESC
LIMIT 10;
