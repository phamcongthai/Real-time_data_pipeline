from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from confluent_kafka import Consumer, Producer

def relay_task():
    c = Consumer({'bootstrap.servers': 'localhost:9094', 'group.id': 'bridge', 'auto.offset.reset': 'earliest'})
    c.subscribe(['glamira_raw'])
    p = Producer({'bootstrap.servers': 'localhost:9092'})
    
    msg = c.poll(1.0)
    if msg:
        p.produce('project_inbound', value=msg.value())
        p.flush()
    c.close()

with DAG('bridge_data', start_date=datetime(2026, 1, 20), schedule_interval='@minutely', catchup=False) as dag:
    PythonOperator(task_id='relay', python_callable=relay_task)