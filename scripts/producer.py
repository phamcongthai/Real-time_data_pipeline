import pandas as pd
import json
import time  # <--- Đã thêm thư viện time
from confluent_kafka import Producer
from pprint import pprint
from datetime import datetime, timezone

# ======================
# Avro / Schema Registry
# ======================
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField


# ======================
# Kafka Producer Config
# ======================
producer_conf = {
    "bootstrap.servers": "localhost:6092,localhost:6093,localhost:6094",
    "client.id": "user-events-producer",
    "acks": "all",
    "enable.idempotence": True,
    "retries": 3,
    "linger.ms": 1000
}

producer = Producer(producer_conf)

# ======================
# Topics (NEW NAMING)
# ======================
TOPIC = "user.events.raw"
DLQ_TOPIC = "user.events.dlq"


# ======================
# Avro Schema (BACKWARD SAFE)
# ======================
value_schema_str = """
{
  "type": "record",
  "name": "UserEvent",
  "namespace": "com.example.user.events",
  "fields": [
    {"name": "event_time", "type": "string"},
    {"name": "event_type", "type": "string"},
    {"name": "product_id", "type": "long"},
    {"name": "category_id", "type": "long"},
    {"name": "category_code", "type": ["null", "string"], "default": null},
    {"name": "brand", "type": ["null", "string"], "default": null},
    {"name": "price", "type": "double"},
    {"name": "user_id", "type": "long"},
    {"name": "user_session", "type": ["null", "string"], "default": null}
  ]
}
"""

# ======================
# Schema Registry Client
# ======================
sr_conf = {
    "url": "http://localhost:6081"
}

schema_registry_client = SchemaRegistryClient(sr_conf)

avro_serializer = AvroSerializer(
    schema_registry_client=schema_registry_client,
    schema_str=value_schema_str
)

# ======================
# Callback / DLQ
# ======================
def delivery_report(err, msg):
    if err is not None:
        print(f"[DELIVERY ERROR] {err}")


def send_to_dlq(original_topic, row, err, key):
    dlq_payload = {
        "original_topic": original_topic,
        "error_type": type(err).__name__,
        "error_message": str(err),
        "payload": row,
        "failed_at": datetime.now(timezone.utc).isoformat()
    }

    producer.produce(
        topic=DLQ_TOPIC,
        key=key,
        value=json.dumps(dlq_payload).encode("utf-8")
    )


# ======================
# Main logic
# ======================
def start_pumping(file_path: str) -> None:
    print(f"Bắt đầu đọc file {file_path}")
    print("Tốc độ 500 rows / 15 seconds")
    
    try:
        # THAY ĐỔI 1: chunksize=500
        for i, chunk in enumerate(pd.read_csv(file_path, chunksize=500)):
            
            print(f"\n[Batch {i+1}] Đang xử lý 500 dòng...")

            # 1. Drop invalid keys
            chunk = chunk.dropna(subset=["user_id", "product_id"])

            # 2. Normalize price
            chunk["price"] = pd.to_numeric(chunk["price"], errors="coerce")
            chunk = chunk[chunk["price"] > 0].copy()

            # 3. Normalize brand
            chunk["brand"] = chunk["brand"].fillna("unknown")

            # 4. Normalize time
            chunk["event_time"] = pd.to_datetime(
                chunk["event_time"], 
                errors="coerce"
            ).dt.strftime("%Y-%m-%d %H:%M:%S")

            # 5. NaN → None (Avro union null)
            chunk = chunk.replace({pd.NA: None, float("nan"): None})

            # 6. Type casting
            chunk["product_id"] = chunk["product_id"].astype(int)
            chunk["category_id"] = chunk["category_id"].astype(int)
            chunk["user_id"] = chunk["user_id"].astype(int)

            records = chunk.to_dict(orient="records")

            for row in records:
                key = str(row["user_id"]).encode("utf-8")

                try:
                    value = avro_serializer(
                        row,
                        SerializationContext(TOPIC, MessageField.VALUE)
                    )

                    producer.produce(
                        topic=TOPIC,
                        key=key,
                        value=value,
                        on_delivery=delivery_report
                    )

                except Exception as e:
                    send_to_dlq(TOPIC, row, e, key)

            producer.poll(0)
            
            # THAY ĐỔI 2: Ngủ 10 giây sau mỗi batch
            print(f"Đã gửi xong Batch {i+1}. Đang chờ 15 giây...")
            time.sleep(15)

    finally:
        print("Đang flush message còn lại...")
        producer.flush()
        print("Hoàn tất.")


# ======================
# Entry point
# ======================
if __name__ == "__main__":
    metadata = producer.list_topics(timeout=10)
    pprint(vars(metadata))
    start_pumping("data/2019-Oct.csv")