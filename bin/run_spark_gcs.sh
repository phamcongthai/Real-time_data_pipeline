#!/bin/bash

# Script để chạy Spark streaming từ Kafka sang GCS
source airflow_env/bin/activate

# Chỉ định Python cho Spark
export PYSPARK_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python
export PYSPARK_DRIVER_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python

# QUAN TRỌNG: Cho phép Spark bind vào tất cả interfaces để Prometheus/Grafana kết nối được
export SPARK_LOCAL_IP="0.0.0.0"

# Chạy spark-submit
spark-submit \
  --master "local[2]" \
  --name "Kafka_To_GCS_Stream" \
  --driver-memory 2g \
  --conf "spark.driver.memoryOverhead=512m" \
  --conf "spark.sql.shuffle.partitions=4" \
  --conf "spark.default.parallelism=4" \
  --conf "spark.memory.fraction=0.6" \
  --conf "spark.streaming.backpressure.enabled=true" \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-avro_2.12:3.5.1 \
  --files metrics.properties \
  --conf "spark.metrics.conf=metrics.properties" \
  --conf "spark.ui.prometheus.enabled=true" \
  --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN -XX:+UseG1GC" \
  --conf "spark.executor.extraJavaOptions=-Dlog4j.rootCategory=WARN" \
  --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
  --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
  --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" \
  --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json" \
  scripts/spark_bronze.py