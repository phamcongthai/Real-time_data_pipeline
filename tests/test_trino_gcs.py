#!/usr/bin/env python3
"""
Test script để kiểm tra Trino có thể kết nối và query GCS Gold data
"""

import sys
from trino.dbapi import connect
from trino.auth import BasicAuthentication

# Kết nối đến Trino
conn = connect(
    host='localhost',
    port=8086,
    user='admin',
    catalog='hive',
    schema='default',
)

cursor = conn.cursor()

print("=" * 60)
print("TRINO GCS CONNECTION TEST")
print("=" * 60)

# 1. Show catalogs
print("\n1. Available Catalogs:")
cursor.execute("SHOW CATALOGS")
for row in cursor.fetchall():
    print(f"   - {row[0]}")

# 2. Show schemas in hive catalog
print("\n2. Schemas in Hive catalog:")
cursor.execute("SHOW SCHEMAS IN hive")
for row in cursor.fetchall():
    print(f"   - {row[0]}")

# 3. Tạo schema gold nếu chưa có
print("\n3. Creating 'gold' schema in GCS...")
try:
    cursor.execute("""
        CREATE SCHEMA IF NOT EXISTS hive.gold
        WITH (location = 'gs://user-events-datalake/gold/')
    """)
    print("   ✅ Schema 'gold' created successfully!")
except Exception as e:
    print(f"   ⚠️  Error creating schema: {e}")

# 4. Show schemas again
print("\n4. Schemas after creation:")
cursor.execute("SHOW SCHEMAS IN hive")
for row in cursor.fetchall():
    print(f"   - {row[0]}")

# 5. Thử tạo external table cho dim_date
print("\n5. Creating external table 'dim_date'...")
try:
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS hive.gold.dim_date (
            date_id INTEGER,
            date DATE,
            year INTEGER,
            month INTEGER,
            day INTEGER
        )
        WITH (
            external_location = 'gs://user-events-datalake/gold/dim_date',
            format = 'PARQUET'
        )
    """)
    print("   ✅ Table 'dim_date' created successfully!")
except Exception as e:
    print(f"   ⚠️  Error creating table: {e}")

# 6. Show tables in gold schema
print("\n6. Tables in 'gold' schema:")
try:
    cursor.execute("SHOW TABLES IN hive.gold")
    tables = cursor.fetchall()
    if tables:
        for row in tables:
            print(f"   - {row[0]}")
    else:
        print("   (No tables yet)")
except Exception as e:
    print(f"   ⚠️  Error listing tables: {e}")

# 7. Test query (nếu có data)
print("\n7. Testing query on dim_date:")
try:
    cursor.execute("SELECT COUNT(*) as row_count FROM hive.gold.dim_date")
    result = cursor.fetchone()
    print(f"   ✅ Row count: {result[0]}")
    
    if result[0] > 0:
        cursor.execute("SELECT * FROM hive.gold.dim_date LIMIT 5")
        print("\n   Sample data:")
        for row in cursor.fetchall():
            print(f"   {row}")
except Exception as e:
    print(f"   ⚠️  Error querying table: {e}")

print("\n" + "=" * 60)
print("TEST COMPLETED")
print("=" * 60)

cursor.close()
conn.close()
