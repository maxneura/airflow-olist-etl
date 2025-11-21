from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import time

#Функции для тасков
def start_task():
    print("Pipeline started")
def fetch_raw_data():
    time.sleep(2)
    print("Raw data fetched")
def process_data():
    print("Data processed")
def finish_task():
    print("Pipeline finished")


#Определяем DAG
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='simple_pipeline_dag',
    default_args=default_args,
    description='Simple hourly pipeline DAG',
    schedule_interval='@hourly',  # каждый час
    start_date=datetime(2025, 11, 2),
    catchup=False,
    tags=['example'],
) as dag:
    start = PythonOperator(
        task_id='start',
        python_callable=start_task
    )

    fetch_raw_data = PythonOperator(
        task_id='fetch_raw_data',
        python_callable=fetch_raw_data
    )

    process_data = PythonOperator(
        task_id='process_data',
        python_callable=process_data
    )

    finish = PythonOperator(
        task_id='finish',
        python_callable=finish_task
    )
    
    #Зависимости
    start >> fetch_raw_data >> process_data >> finish
