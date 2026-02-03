from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import requests
from confluent_kafka import Producer

# --- CẤU HÌNH ---
KAFKA_SERVER = '172.26.96.1:9092'
KAFKA_TOPIC = 'tracking_web_event'

def delivery_report(err, msg):
    if err is not None:
        print(f'Lỗi gửi tin nhắn: {err}')
    else:
        print(f'Tin nhắn đã gửi tới {msg.topic()} [Partition: {msg.partition()}]')

def stream_data_to_kafka():
    # 1. Lấy dữ liệu từ API (Sử dụng API random user làm ví dụ dữ liệu khách hàng)
    res = requests.get("https://randomuser.me/api/")
    res = res.json()['results'][0]
    
    # Thêm thông tin thời gian thực
    res['event_time'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    res['source'] = 'glamira_web'

    # 2. Cấu hình Kafka Producer
    p = Producer({'bootstrap.servers': KAFKA_SERVER})

    # 3. Đẩy dữ liệu vào Kafka
    try:
        p.produce(
            KAFKA_TOPIC, 
            json.dumps(res).encode('utf-8'), 
            callback=delivery_report
        )
        p.flush() # Đợi gửi xong mới kết thúc task
    except Exception as e:
        print(f"Lỗi khi đẩy vào Kafka: {e}")

# --- KHAI BÁO DAG ---
default_args = {
    'owner': 'thaipc',
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=10)
}

with DAG(
    'tracking_web_event_pipeline',
    default_args=default_args,
    schedule_interval='*/1 * * * *', # Chạy mỗi phút 1 lần
    catchup=False
) as dag:

    streaming_task = PythonOperator(
        task_id='fetch_and_stream_to_kafka',
        python_callable=stream_data_to_kafka
    )