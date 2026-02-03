#!/bin/bash

# =================================================================
# Script: submit_silver.sh
# Chức năng: Chạy Spark Streaming xử lý dữ liệu từ Bronze sang Silver
# Tối ưu hóa: Dành cho máy 8GB RAM (WSL2 4GB)
# =================================================================

# 1. Kích hoạt môi trường ảo Python
source airflow_env/bin/activate

# 2. Cấu hình định danh Python cho Spark
export PYSPARK_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python
export PYSPARK_DRIVER_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python

# 3. Cấu hình mạng
export SPARK_LOCAL_IP="0.0.0.0"

# 4. Thực thi Spark Submit (Cấu hình cực thấp để tránh lỗi Killed)
spark-submit \
  --master "local[1]" \
  --name "Bronze_To_Silver_Stream" \
  \
  --driver-memory 800m \
  --conf "spark.driver.memoryOverhead=128m" \
  \
  --conf "spark.sql.shuffle.partitions=1" \
  --conf "spark.default.parallelism=1" \
  --conf "spark.memory.fraction=0.5" \
  --conf "spark.ui.enabled=false" \
  \
  --conf "spark.sql.streaming.stateStore.maintenanceInterval=60s" \
  --conf "spark.sql.streaming.multipleWatermarkPolicy=min" \
  --conf "spark.sql.streaming.schemaInference=true" \
  \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  --packages org.apache.spark:spark-avro_2.12:3.5.1 \
  \
  --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN -XX:+UseG1GC" \
  \
  --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
  --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
  --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" \
  --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json" \
  \
  scripts/spark_silver.py