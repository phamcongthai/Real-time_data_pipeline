from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    expr,
    to_timestamp,
    year,
    month,
    dayofmonth,
    current_timestamp,
    lit
)
from pyspark.sql.avro.functions import from_avro
from confluent_kafka.schema_registry import SchemaRegistryClient
import time
from datetime import datetime

# ======================================================
# CONFIG
# ======================================================

KAFKA_BOOTSTRAP = (
    "172.26.97.175:6092,"
    "172.26.97.175:6093,"
    "172.26.97.175:6094"
)

TOPIC = "user.events.raw"
SCHEMA_REGISTRY_URL = "http://localhost:6081"

BRONZE_PATH = "gs://user-events-datalake/bronze"
CHECKPOINT_PATH = "gs://user-events-datalake/spark_ckpt/bronze_user_events"

GCP_KEY_PATH = "/home/thaipc/gcp/spark-gcs-sa.json"

SOURCE_SYSTEM = "kafka"

# ======================================================
# FETCH LATEST AVRO SCHEMA
# ======================================================

print("[INIT] Connecting to Schema Registry...")
sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
subject = f"{TOPIC}-value"

latest = sr_client.get_latest_version(subject)
reader_schema = latest.schema.schema_str
schema_version = latest.version

print(f"[INIT] Schema loaded | version={schema_version}")

# ======================================================
# SPARK SESSION
# ======================================================

print("[INIT] Starting Spark session...")

spark = (
    SparkSession.builder
    .appName("Kafka_To_GCS_Bronze")
    .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
    .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
    .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
    .config("spark.hadoop.google.cloud.auth.service.account.json.keyfile", GCP_KEY_PATH)
    .config("spark.hadoop.fs.gs.outputformat.type", "FLUSHABLE_OR_SYNCABLE")
    .config("spark.hadoop.fs.gs.status.parallel.enable", "true")
    .config("spark.sql.streaming.fileSink.log.cleanupDelay", "10m")
    .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ======================================================
# READ STREAM FROM KAFKA
# ======================================================

print("[STREAM] Subscribing to Kafka topic:", TOPIC)
print("[STREAM] Đang chờ dữ liệu từ Kafka ...")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 1000)
    .load()
)

# ======================================================
# DECODE AVRO + KAFKA METADATA
# ======================================================

parsed_df = (
    raw_df
    .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        from_avro(
            expr("substring(value, 6, length(value) - 5)"),
            reader_schema,
            {"schemaRegistryUrl": SCHEMA_REGISTRY_URL}
        ).alias("data")
    )
    .where(col("data").isNotNull())
    .select(
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "data.*"
    )
)

# ======================================================
# EVENT TIME & PARTITIONS
# ======================================================

event_time_df = (
    parsed_df
    .withColumn("event_time", to_timestamp(col("event_time")))
    .withColumn("year", year(col("event_time")))
    .withColumn("month", month(col("event_time")))
    .withColumn("day", dayofmonth(col("event_time")))
)

# ======================================================
# INGESTION METADATA
# ======================================================

bronze_df = (
    event_time_df
    .withColumn("ingest_time", current_timestamp())
    .withColumn("source_system", lit(SOURCE_SYSTEM))
    .withColumn("schema_version", lit(schema_version))
)

# ======================================================
# WRITE TO GCS - BRONZE
# ======================================================

def write_batch(batch_df, batch_id):
    trigger_time = datetime.utcnow().isoformat()

    print(f"\n[TRIGGER] Batch {batch_id} fired at {trigger_time}")
    print("[TRIGGER] Polling Kafka for new records...")

    if batch_df.isEmpty():
        print(f"[BATCH {batch_id}] No data received. Waiting for next trigger.")
        return

    start_time = time.time()
    row_count = batch_df.count()

    print(f"[BATCH {batch_id}] Received {row_count} records")
    print(f"[BATCH {batch_id}] Writing data to Bronze layer...")

    (
        batch_df
        .repartition(1, "year", "month", "day")
        .write
        .mode("append")
        .partitionBy("year", "month", "day")
        .format("parquet")
        .save(BRONZE_PATH)
    )

    duration = time.time() - start_time

    print(
        f"[BATCH {batch_id}] Write completed | "
        f"rows={row_count} | duration={duration:.2f}s | "
        f"path={BRONZE_PATH}"
    )

# ======================================================
# START STREAMING QUERY
# ======================================================

print("[STREAM] Streaming query started")
print("[STREAM] Trigger interval: 10 seconds")

query = (
    bronze_df.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
