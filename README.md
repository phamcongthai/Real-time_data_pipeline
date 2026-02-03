# Airflow GCS Data Pipeline

## Table of Contents
- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Data Pipeline](#data-pipeline)
- [Query Engines](#query-engines)
- [Services](#services)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)

## Project Overview

Real-time data pipeline for user event processing using Apache Kafka, Apache Spark, and Google Cloud Storage. The pipeline implements a medallion architecture (Bronze/Silver/Gold) with dimensional modeling for analytics.

**Key Features:**
- Real-time event ingestion from Kafka
- Multi-layer data processing (Bronze → Silver → Gold)
- Star schema data warehouse in GCS
- SQL query interface via Spark Thrift Server
- BI visualization with Apache Superset

## Architecture

### Data Flow
```
Kafka → Spark (Bronze) → GCS (Parquet)
  ↓
Spark (Silver) → GCS (Cleaned, Partitioned)
  ↓
Spark (Gold) → GCS (Star Schema DWH)
  ↓
Spark SQL Thrift Server ← Superset (BI)
```

### Data Layers

**Bronze Layer**
- Raw events from Kafka topics
- Format: Parquet
- Location: `gs://user-events-datalake/bronze/`

**Silver Layer**
- Cleaned and standardized events
- Deduplication and data quality checks
- Partitioned by year/month/day
- Location: `gs://user-events-datalake/silver/user_events/`

**Gold Layer**
- Dimensional model (Star Schema)
- Dimension tables: `dim_date`, `dim_event`
- Fact table: `fact_user_event`
- Location: `gs://user-events-datalake/gold/`

## Project Structure

```
airflow_project/
├── bin/                              # Executable scripts
│   ├── run_spark_gcs.sh             # Execute Spark jobs with GCS
│   └── start_spark_thrift_server.sh # Start Spark SQL Thrift Server
│
├── config/                          # Configuration files
│   ├── metrics.properties           # Metrics configuration
│   └── prometheus.yml               # Prometheus monitoring config
│
├── dags/                            # Airflow DAG definitions
│   ├── dag_tracking_web.py
│   ├── fetch_from_partner.py
│   └── ingest_glamira_relay.py
│
├── hive-conf/                       # Hive/Hadoop configuration
│   └── core-site.xml                # GCS filesystem configuration
│
├── scripts/                         # Data processing scripts
│   ├── spark_bronze.py              # Kafka to Bronze layer
│   ├── spark_silver.py              # Bronze to Silver transformation
│   ├── spark_gold.py                # Silver to Gold (Star Schema)
│   ├── create_gold_tables.sql       # Table DDL for query engines
│   └── producer.py                  # Kafka event producer
│
├── submits/                         # Spark submission wrappers
│   ├── submit_bronze.sh
│   ├── submit_silver.sh
│   └── submit_gold.sh
│
├── tests/                           # Test suites
│   ├── test_gold_query.py           # Gold layer query validation
│   ├── test_gold_data.sh            # Data accessibility tests
│   └── test_trino_gcs.py            # Trino GCS connection tests
│
├── trino/                           # Trino configuration
│   └── etc/
│       ├── catalog/                 # Catalog definitions (Hive, TPCH)
│       ├── config.properties        # Coordinator configuration
│       ├── jvm.config              # JVM options
│       ├── log.properties          # Logging configuration
│       ├── node.properties         # Node metadata
│       └── gcs-key.json            # GCS service account key
│
├── jars/                            # Java dependencies
│   └── kafka-avro-serializer-7.5.0.jar
│
├── docker-compose.yml               # Docker services orchestration
├── gcs-connector-hadoop3-2.2.13-shaded.jar  # GCS connector for Hadoop
└── README.md                        # This documentation

```

## Prerequisites

- Docker and Docker Compose
- Google Cloud Platform account with GCS access
- GCS service account key file
- Python 3.8+ with virtual environment
- Apache Spark 3.x

## Quick Start

### 1. Start Infrastructure Services

```bash
docker-compose up -d
```

Services started:
- Kafka brokers (ports 6092, 6093)
- Schema Registry (port 6081)
- Hive Metastore (port 9083)
- Superset (port 8085)
- PostgreSQL (metadata store)

### 2. Verify Services

```bash
docker-compose ps
```

All containers should show status as `healthy` or `running`.

### 3. Initialize Python Environment

```bash
source airflow_env/bin/activate
```

## Data Pipeline

### Stage 1: Bronze Layer (Ingestion)

Ingest raw events from Kafka to GCS:

```bash
./submits/submit_bronze.sh
```

**Output**: `gs://user-events-datalake/bronze/`

### Stage 2: Silver Layer (Transformation)

Clean, standardize, and partition data:

```bash
./submits/submit_silver.sh
```

**Output**: `gs://user-events-datalake/silver/user_events/`

**Partitioning**: `p_year/p_month/p_day`

### Stage 3: Gold Layer (Data Warehouse)

Create dimensional model with fact and dimension tables:

```bash
./submits/submit_gold.sh
```

**Output**: `gs://user-events-datalake/gold/`

**Tables**:
- `dim_date` - Date dimension (partitioned by year, month)
- `dim_event` - Event type dimension
- `fact_user_event` - User event facts (partitioned by date_id)

## Query Engines

### Spark SQL Thrift Server (Recommended)

Provides JDBC/ODBC interface for querying Gold layer data.

**Start Server**:
```bash
./bin/start_spark_thrift_server.sh
```

**JDBC URL**: `jdbc:hive2://localhost:10000/gold`

**Connect from Superset**:
1. Navigate to http://localhost:8085
2. Login: `admin` / `admin`
3. Settings → Database Connections → Add Database
4. Select: Apache Hive
5. SQLAlchemy URI: `hive://localhost:10000/gold`

**Note**: Authentication may require `?auth=NOSASL` parameter if connection fails.

### Alternative: Direct Spark SQL

For ad-hoc queries without Thrift Server:

```bash
source airflow_env/bin/activate
spark-sql \
  --jars gcs-connector-hadoop3-2.2.13-shaded.jar \
  --conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem \
  --conf spark.hadoop.google.cloud.auth.service.account.json.keyfile=/home/thaipc/gcp/spark-gcs-sa.json
```

### Trino Status

Trino GCS integration is currently not functional due to connector compatibility issues. Use Spark SQL Thrift Server as the primary query engine.

## Services

| Service | Port | Username | Password | Purpose |
|---------|------|----------|----------|---------|
| Kafka Broker A | 6092 | - | - | Message broker (controller + broker) |
| Kafka Broker B | 6093 | - | - | Message broker (broker only) |
| Schema Registry | 6081 | - | - | Avro schema management |
| Hive Metastore | 9083 | - | - | Table metadata service |
| Superset | 8085 | admin | admin | Business intelligence dashboard |
| Trino | 8086 | - | - | SQL query engine (inactive) |
| Spark Thrift Server | 10000 | - | - | SQL interface for Spark |

## Testing

### Validate Gold Layer Data

```bash
source airflow_env/bin/activate
python tests/test_gold_query.py
```

Expected output:
- Table row counts
- Sample data from each table
- Join query validation

### Test GCS Connectivity

```bash
./bin/run_spark_gcs.sh scripts/spark_gold.py
```

Verifies Spark can read/write to GCS bucket.

### Verify Thrift Server

```bash
beeline -u "jdbc:hive2://localhost:10000/gold" -e "SHOW TABLES;"
```

## Troubleshooting

### Spark Job Failures

**Check GCS credentials**:
```bash
cat /home/thaipc/gcp/spark-gcs-sa.json
```

**Verify GCS connector**:
```bash
ls -lh gcs-connector-hadoop3-2.2.13-shaded.jar
```

### Superset Connection Issues

**Test from container**:
```bash
docker exec superset curl http://trino:8080/v1/info
```

**Check network**:
```bash
docker network inspect kafka-spark-network
```

### Hive Metastore Errors

**View logs**:
```bash
docker logs hive-metastore --tail 100
```

**Restart service**:
```bash
docker-compose restart hive-metastore
```

## Data Schema

### dim_date
```sql
date_id   INT         -- YYYYMMDD format
date      DATE        -- Calendar date
day       INT         -- Day of month
year      INT         -- Year (partition key)
month     INT         -- Month (partition key)
```

### dim_event
```sql
event_id     BIGINT     -- Unique event type ID
event_type   STRING     -- Event type name (view, cart, purchase)
```

### fact_user_event
```sql
user_id      STRING         -- User identifier
event_id     BIGINT         -- Foreign key to dim_event
event_time   TIMESTAMP      -- Event occurrence time
created_at   TIMESTAMP      -- Record creation time
date_id      INT            -- Foreign key to dim_date (partition key)
```

## Configuration

### GCS Authentication

Service account key location: `/home/thaipc/gcp/spark-gcs-sa.json`

Required permissions:
- `storage.objects.get`
- `storage.objects.list`
- `storage.objects.create`

### Spark Configuration

GCS connector automatically configured in all Spark jobs via:
- `spark.hadoop.fs.gs.impl`
- `spark.hadoop.google.cloud.auth.service.account.json.keyfile`

## Monitoring

Prometheus metrics available at configured endpoints (see `config/prometheus.yml`).

## License

Internal project - All rights reserved

## Contact

For questions or issues, contact the data engineering team.
