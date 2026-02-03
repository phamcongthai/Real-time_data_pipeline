#!/bin/bash

# =================================================================
# Script: submit_gold.sh
# Purpose: Run Spark BATCH job to build GOLD Data Warehouse (Star Schema)
# Source: SILVER
# Target: GOLD (Fact + Dimensions)
# =================================================================

# 1. Activate Python virtual environment
source airflow_env/bin/activate

# 2. Configure Python for Spark
export PYSPARK_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python
export PYSPARK_DRIVER_PYTHON=/home/thaipc/airflow_project/airflow_env/bin/python

# 3. Spark UI network config
export SPARK_LOCAL_IP="0.0.0.0"

# =================================================================
# 4. Spark Submit (BATCH MODE)
# =================================================================
spark-submit \
  --master "local[2]" \
  --name "Silver_To_Gold_DWH_Batch" \
  \
  --driver-memory 2g \
  --conf "spark.driver.memoryOverhead=512m" \
  \
  --conf "spark.sql.shuffle.partitions=4" \
  --conf "spark.default.parallelism=4" \
  \
  --conf "spark.memory.fraction=0.6" \
  --conf "spark.sql.adaptive.enabled=true" \
  \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  \
  --files metrics.properties \
  --conf "spark.metrics.conf=metrics.properties" \
  --conf "spark.ui.prometheus.enabled=true" \
  \
  --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN -XX:+UseG1GC" \
  --conf "spark.executor.extraJavaOptions=-Dlog4j.rootCategory=WARN" \
  \
  --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
  --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
  --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" \
  --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json" \
  \
  --conf "spark.hadoop.fs.gs.working.dir=/" \
  --conf "spark.hadoop.fs.gs.path.encoding=UTF-8" \
  --conf "spark.hadoop.fs.gs.status.parallel.enable=true" \
  \
  scripts/spark_gold.py
