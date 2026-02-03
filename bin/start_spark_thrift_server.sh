#!/bin/bash
# ==========================================================
# SPARK SQL THRIFT SERVER - GCS Query Engine for Superset
# ==========================================================
# Thrift Server cho phép query Spark tables qua JDBC/ODBC
# Tương tự Trino nhưng đã hoạt động với GCS
# ==========================================================

set -e

echo "🚀 Starting Spark SQL Thrift Server..."

# Đường dẫn
SPARK_HOME=${SPARK_HOME:-/opt/spark}
GCS_JAR="/home/thaipc/airflow_project/gcs-connector-hadoop3-2.2.13-shaded.jar"
GCS_KEY="/home/thaipc/gcp/spark-gcs-sa.json"

# Kiểm tra files
if [ ! -f "$GCS_JAR" ]; then
    echo "❌ GCS JAR not found: $GCS_JAR"
    exit 1
fi

if [ ! -f "$GCS_KEY" ]; then
    echo "❌ GCS Key not found: $GCS_KEY"
    exit 1
fi

echo "✅ GCS JAR: $GCS_JAR"
echo "✅ GCS Key: $GCS_KEY"

# Tạo init script để register Gold tables
cat > /tmp/spark_init_gold_tables.sql << 'EOF'
-- Register Gold tables từ GCS
CREATE DATABASE IF NOT EXISTS gold;
USE gold;

-- dim_date
CREATE EXTERNAL TABLE IF NOT EXISTS dim_date (
    date_id INT,
    `date` DATE,
    `day` INT,
    `year` INT,
    `month` INT
)
USING PARQUET
PARTITIONED BY (`year`, `month`)
LOCATION 'gs://user-events-datalake/gold/dim_date';

-- dim_event
CREATE EXTERNAL TABLE IF NOT EXISTS dim_event (
    event_id BIGINT,
    event_type STRING
)
USING PARQUET
LOCATION 'gs://user-events-datalake/gold/dim_event';

-- fact_user_event
CREATE EXTERNAL TABLE IF NOT EXISTS fact_user_event (
    user_id STRING,
    event_id BIGINT,
    event_time TIMESTAMP,
    created_at TIMESTAMP,
    date_id INT
)
USING PARQUET
PARTITIONED BY (date_id)
LOCATION 'gs://user-events-datalake/gold/fact_user_event';

-- Recover partitions
MSCK REPAIR TABLE dim_date;
MSCK REPAIR TABLE fact_user_event;

-- Show tables
SHOW TABLES;
EOF

echo "✅ Init SQL script created"

# Start Thrift Server
echo "🔥 Launching Thrift Server on port 10000..."
echo "   JDBC URL: jdbc:hive2://localhost:10000/gold"
echo ""

$SPARK_HOME/sbin/start-thriftserver.sh \
    --master local[2] \
    --name "SparkSQL_GCS_ThriftServer" \
    --driver-memory 2g \
    --executor-memory 2g \
    --jars "$GCS_JAR" \
    --conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem \
    --conf spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS \
    --conf spark.hadoop.google.cloud.auth.service.account.enable=true \
    --conf spark.hadoop.google.cloud.auth.service.account.json.keyfile="$GCS_KEY" \
    --conf spark.sql.warehouse.dir=gs://user-events-datalake/spark-warehouse \
    --hiveconf hive.server2.thrift.port=10000 \
    --hiveconf hive.server2.thrift.bind.host=0.0.0.0

echo ""
echo "✅ Thrift Server started!"
echo ""
echo "📊 Connect from Superset:"
echo "   Database Type: Apache Hive"
echo "   SQLAlchemy URI: hive://localhost:10000/gold"
echo ""
echo "🧪 Test connection:"
echo "   beeline -u jdbc:hive2://localhost:10000/gold -f /tmp/spark_init_gold_tables.sql"
echo ""
echo "📝 Check status:"
echo "   tail -f $SPARK_HOME/logs/spark-*-thriftserver-*.out"
