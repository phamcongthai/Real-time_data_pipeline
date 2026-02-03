from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from confluent_kafka import Consumer, Producer
import json
import logging

# Cấu hình
REMOTE_CONF = {
    'bootstrap.servers': '46.202.167.130:9094,46.202.167.130:9194,46.202.167.130:9294',
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'kafka',
    'sasl.password': 'UnigapKafka@2024',
    'group.id': 'airflow_relay_group',
    'auto.offset.reset': 'latest'
}

LOCAL_CONF = {
    'bootstrap.servers': '172.26.96.1:9092'
}

TOPIC_NGUON = "product_view"
TOPIC_DICH = "tracking_web_event"

def relay_kafka_data():
    logging.info("--- Khởi tạo Relay bằng Confluent-Kafka ---")
    
    consumer = Consumer(REMOTE_CONF)
    producer = Producer(LOCAL_CONF)
    
    consumer.subscribe([TOPIC_NGUON])
    
    count = 0
    try:
        # Thử lấy dữ liệu trong vòng 20 giây
        end_time = datetime.now() + timedelta(seconds=20)
        
        while datetime.now() < end_time:
            msg = consumer.poll(1.0) # Chờ tối đa 1s cho mỗi tin nhắn
            
            if msg is None:
                continue
            if msg.error():
                logging.error(f"Consumer error: {msg.error()}")
                continue

            # Gửi sang Local Kafka
            data = msg.value()
            producer.produce(TOPIC_DICH, value=data)
            count += 1
            
            if count >= 50:
                break
        
        producer.flush()
        logging.info(f"--- Đã trung chuyển thành công {count} bản tin ---")
        
    except Exception as e:
        logging.error(f"Lỗi: {e}")
        raise e
    finally:
        consumer.close()

with DAG(
    'glamira_ingest_final',
    default_args={'owner': 'thaipc', 'start_date': datetime(2026, 1, 1)},
    schedule_interval='*/2 * * * *',
    catchup=False
) as dag:

    task_relay = PythonOperator(
        task_id='relay_remote_to_local',
        python_callable=relay_kafka_data
    )