from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    year,
    month,
    dayofmonth
)

# =============================================================================
# Spark Session Configuration
# =============================================================================
print(" [INFO] Dang khoi tao Spark Session...")
spark = (
    SparkSession.builder
    .appName("Silver_Layer_Processing_User_Events")
    .config("spark.sql.streaming.schemaInference", "true") 
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print(" [INFO] Spark Session da san sang.")

# =============================================================================
# Paths Configuration
# =============================================================================
BRONZE_PATH = "gs://user-events-datalake/bronze/"
SILVER_PATH = "gs://user-events-datalake/silver/user_events/"
CHECKPOINT_PATH = "gs://user-events-datalake/spark_ckpt/silver_user_events/"

# =============================================================================
# Read Bronze (Streaming)
# =============================================================================
print(f" [READ] Bat dau theo doi luong du lieu tai: {BRONZE_PATH}")
bronze_df = (
    spark.readStream
    .format("parquet")
    .option("recursiveFileLookup", "true") 
    .load(BRONZE_PATH)
)

# =============================================================================
# Standardize & Logic Phân Cấp
# =============================================================================
silver_clean_df = (
    bronze_df
    .withColumn("event_time", to_timestamp(col("event_time")))
    .withColumn("ingest_time", to_timestamp(col("ingest_time")))
    .withColumn("p_year", year(col("event_time")))
    .withColumn("p_month", month(col("event_time")))
    .withColumn("p_day", dayofmonth(col("event_time")))
)

# =============================================================================
# Watermarking & Deduplication
# =============================================================================
silver_dedup_df = (
    silver_clean_df
    .withWatermark("event_time", "10 minutes")
    .dropDuplicates(["topic", "partition", "offset"])
)

# =============================================================================
# Logic hien thi trang thai tung Batch (ForeachBatch)
# =============================================================================
def process_batch(df, batch_id):
    # Ham nay se chay moi khi co du lieu moi duoc ghi vao Silver
    record_count = df.count()
    print(f" >>> [BATCH {batch_id}] Dang xu ly {record_count} ban ghi moi...")
    
    if record_count > 0:
        # Hien thi schema tai batch dau tien de kiem tra
        if batch_id == 0:
            print(" [SCHEMA] Cau truc du lieu nhan duoc:")
            df.printSchema()
        
        # Ghi du lieu vao Silver Path (Thuc thi ghi thuc te)
        # Luu y: Khi dung foreachBatch, chung ta dung df.write (static) thay vi df.writeStream
        df.write.format("parquet") \
            .mode("append") \
            .partitionBy("p_year", "p_month", "p_day") \
            .save(SILVER_PATH)
        
        print(f" [SUCCESS] Batch {batch_id}: Da ghi {record_count} ban ghi vao Silver Layer.")
    else:
        print(f" [IDLE] Batch {batch_id}: Khong co du lieu moi.")

# =============================================================================
# Write to Silver Layer
# =============================================================================
print(f" [WRITE] Bat dau luong ghi vao Silver tai: {SILVER_PATH}")

query = (
    silver_dedup_df.writeStream
    .foreachBatch(process_batch) # Su dung ham process_batch de kiem soat viec in log
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

print(" [STATUS] Streaming Query dang chay. Cho du lieu tu Bronze...")
query.awaitTermination()