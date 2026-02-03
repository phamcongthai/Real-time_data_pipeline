#!/bin/bash
# Quick test: Query Gold layer từ GCS

source airflow_env/bin/activate

spark-submit \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  --conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem \
  --conf spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS \
  --conf spark.hadoop.google.cloud.auth.service.account.enable=true \
  --conf spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json \
  << 'PYSPARK_CODE'

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Test_Gold_Layer").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("🔍 TESTING GOLD LAYER DATA")
print("="*60 + "\n")

# Test 1: dim_date
print("📅 1. DIM_DATE")
try:
    dim_date = spark.read.parquet("gs://user-events-datalake/gold/dim_date")
    count = dim_date.count()
    print(f"   ✅ Total records: {count}")
    print("   Sample data:")
    dim_date.show(5, truncate=False)
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 2: dim_event
print("\n📝 2. DIM_EVENT")
try:
    dim_event = spark.read.parquet("gs://user-events-datalake/gold/dim_event")
    count = dim_event.count()
    print(f"   ✅ Total records: {count}")
    print("   Sample data:")
    dim_event.show(5, truncate=False)
except Exception as e:
    print(f"   ❌ Error: {e}")

# Test 3: fact_user_event
print("\n📊 3. FACT_USER_EVENT")
try:
    fact = spark.read.parquet("gs://user-events-datalake/gold/fact_user_event")
    count = fact.count()
    print(f"   ✅ Total records: {count}")
    print("   Sample data:")
    fact.show(5, truncate=False)
    
    # Partition info
    print("\n   Partitions:")
    fact.select("date_id").distinct().orderBy("date_id", ascending=False).show(10)
except Exception as e:
    print(f"   ❌ Error: {e}")

print("\n" + "="*60)
print("✅ TEST COMPLETED")
print("="*60 + "\n")

spark.stop()
PYSPARK_CODE
