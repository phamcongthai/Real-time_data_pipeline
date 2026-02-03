# ======================================================
# GOLD LAYER - DATA WAREHOUSE (STAR SCHEMA)
# Source: SILVER
# Target: GOLD (Fact + Dimensions)
# Engine: Apache Spark (Batch)
# ======================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    year,
    month,
    dayofmonth,
    date_format,
    monotonically_increasing_id,
    current_timestamp
)

# ======================================================
# SPARK SESSION
# ======================================================
spark = (
    SparkSession.builder
    .appName("Silver_To_Gold_DWH_Star_Schema")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ======================================================
# PATH CONFIG
# ======================================================
SILVER_PATH = "gs://user-events-datalake/silver/user_events/"
GOLD_PATH = "gs://user-events-datalake/gold/"

# ======================================================
# READ SILVER (DETAIL LEVEL)
# ======================================================
silver_df = (
    spark.read
    .format("parquet")
    .load(SILVER_PATH)
)

# Assumed SILVER schema:
# - user_id (string)
# - event_type (string)
# - event_time (timestamp)

# ======================================================
# DIMENSION: DATE
# ======================================================
dim_date = (
    silver_df
    .select(to_date(col("event_time")).alias("date"))
    .distinct()
    .withColumn("date_id", date_format(col("date"), "yyyyMMdd").cast("int"))
    .withColumn("year", year(col("date")))
    .withColumn("month", month(col("date")))
    .withColumn("day", dayofmonth(col("date")))
)

(
    dim_date
    .write
    .mode("overwrite")
    .partitionBy("year", "month")
    .format("parquet")
    .save(GOLD_PATH + "dim_date")
)

# ======================================================
# DIMENSION: EVENT
# ======================================================
dim_event = (
    silver_df
    .select("event_type")
    .distinct()
    .withColumn("event_id", monotonically_increasing_id())
)

(
    dim_event
    .write
    .mode("overwrite")
    .format("parquet")
    .save(GOLD_PATH + "dim_event")
)

# ======================================================
# FACT TABLE: USER EVENT (DETAIL GRAIN)
# Grain: 1 row = 1 user event
# ======================================================
fact_user_event = (
    silver_df
    .withColumn("event_date", to_date(col("event_time")))
    .join(
        dim_date.select("date", "date_id"),
        col("event_date") == col("date"),
        "left"
    )
    .join(
        dim_event,
        on="event_type",
        how="left"
    )
    .select(
        col("user_id"),
        col("event_id"),
        col("date_id"),
        col("event_time"),
        current_timestamp().alias("created_at")
    )
)

(
    fact_user_event
    .write
    .mode("overwrite")
    .partitionBy("date_id")
    .format("parquet")
    .save(GOLD_PATH + "fact_user_event")
)

print("[SUCCESS] GOLD DWH Star Schema created successfully.")
