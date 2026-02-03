#!/bin/bash

# =================================================================
# Script: submit_bronze.sh
# Chức năng: Chạy Spark Streaming từ Kafka sang Bronze (GCS)
# Tối ưu hóa: Dành cho máy 8GB RAM (WSL2 4GB)
# =================================================================

source airflow_env/bin/activate

export PYSPARK_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python
export PYSPARK_DRIVER_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python

# Chỉ bind Spark UI nếu thực sự cần, giảm thiểu overhead mạng
export SPARK_LOCAL_IP="0.0.0.0"

spark-submit \
  --master "local[1]" \
  --name "Kafka_To_GCS_Bronze" \
  --driver-memory 800m \
  --conf "spark.driver.memoryOverhead=128m" \
  --conf "spark.sql.shuffle.partitions=1" \
  --conf "spark.default.parallelism=1" \
  --conf "spark.memory.fraction=0.5" \
  --conf "spark.ui.enabled=false" \
  --conf "spark.streaming.backpressure.enabled=true" \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-avro_2.12:3.5.1 \
  --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN -XX:+UseG1GC" \
  --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
  --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
  --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" \
  --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json" \
  scripts/spark_bronze.py