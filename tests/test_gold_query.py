from pyspark.sql import SparkSession

# Khởi tạo Spark với GCS config
spark = (
    SparkSession.builder
    .appName("Test_Gold_Layer_GCS")
    .config("spark.jars", "/home/thaipc/airflow_project/gcs-connector-hadoop3-2.2.13-shaded.jar")
    .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
    .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
    .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
    .config("spark.hadoop.google.cloud.auth.service.account.json.keyfile", "/home/thaipc/gcp/spark-gcs-sa.json")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*70)
print("🔍 TESTING GOLD LAYER DATA FROM GCS")
print("="*70 + "\n")

# Test 1: dim_date
print("📅 1. DIM_DATE (gs://user-events-datalake/gold/dim_date)")
print("-" * 70)
try:
    dim_date = spark.read.parquet("gs://user-events-datalake/gold/dim_date")
    count = dim_date.count()
    print(f"✅ Total records: {count:,}")
    if count > 0:
        print("\nSample data:")
        dim_date.show(5, truncate=False)
        print(f"\nPartitions found: {dim_date.select('year', 'month').distinct().count()}")
    else:
        print("⚠️  No data found")
except Exception as e:
    print(f"❌ Error: {str(e)[:200]}")

# Test 2: dim_event
print("\n📝 2. DIM_EVENT (gs://user-events-datalake/gold/dim_event)")
print("-" * 70)
try:
    dim_event = spark.read.parquet("gs://user-events-datalake/gold/dim_event")
    count = dim_event.count()
    print(f"✅ Total records: {count:,}")
    if count > 0:
        print("\nSample data:")
        dim_event.show(10, truncate=False)
    else:
        print("⚠️  No data found")
except Exception as e:
    print(f"❌ Error: {str(e)[:200]}")

# Test 3: fact_user_event
print("\n📊 3. FACT_USER_EVENT (gs://user-events-datalake/gold/fact_user_event)")
print("-" * 70)
try:
    fact = spark.read.parquet("gs://user-events-datalake/gold/fact_user_event")
    count = fact.count()
    print(f"✅ Total records: {count:,}")
    if count > 0:
        print("\nSample data:")
        fact.show(5, truncate=False)
        
        print("\nPartitions (date_id):")
        fact.select("date_id").distinct().orderBy("date_id", ascending=False).show(10, truncate=False)
        
        print("\nEvent distribution by date:")
        fact.groupBy("date_id").count().orderBy("date_id", ascending=False).show(10, truncate=False)
    else:
        print("⚠️  No data found")
except Exception as e:
    print(f"❌ Error: {str(e)[:200]}")

# Test 4: Join query (nếu có data)
print("\n🔗 4. JOIN QUERY TEST")
print("-" * 70)
try:
    # Register temp views
    dim_date = spark.read.parquet("gs://user-events-datalake/gold/dim_date")
    dim_event = spark.read.parquet("gs://user-events-datalake/gold/dim_event")
    fact = spark.read.parquet("gs://user-events-datalake/gold/fact_user_event")
    
    dim_date.createOrReplaceTempView("dim_date")
    dim_event.createOrReplaceTempView("dim_event")
    fact.createOrReplaceTempView("fact_user_event")
    
    # Join query
    result = spark.sql("""
        SELECT 
            d.date,
            e.event_type,
            COUNT(*) as event_count
        FROM fact_user_event f
        JOIN dim_date d ON f.date_id = d.date_id
        JOIN dim_event e ON f.event_id = e.event_id
        GROUP BY d.date, e.event_type
        ORDER BY d.date DESC, event_count DESC
        LIMIT 10
    """)
    
    print("✅ Join query successful!")
    print("\nTop events by date:")
    result.show(10, truncate=False)
    
except Exception as e:
    print(f"❌ Error: {str(e)[:200]}")

print("\n" + "="*70)
print("✅ TEST COMPLETED")
print("="*70 + "\n")

spark.stop()
