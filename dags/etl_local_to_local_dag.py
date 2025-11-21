from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException
from datetime import datetime, timedelta
import json, os

RAW = '/opt/airflow/dags/raw_products.json'
STAGING = '/opt/airflow/dags/staging_products.json'
CLEAN = '/opt/airflow/dags/products_clean.json'


def extract_raw_data():
    print("START extract_raw_data")
    if not os.path.exists(RAW):
        raise AirflowFailException(f"Файл не найден: {RAW}")
    with open(RAW, 'r', encoding='utf-8') as f:
        data = json.load(f)
    with open(STAGING, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2)
    print(f"Прочитано {len(data)} записей, сохранено в {STAGING}")


def transform_data():
    print(" START transform_data")
    if not os.path.exists(STAGING):
        raise AirflowFailException(f"Файл не найден: {STAGING}")
    with open(STAGING, 'r', encoding='utf-8') as f:
        data = json.load(f)
    for d in data:
        d["price"] = int(d["price"])
        d["with_vat"] = round(d["price"] * 1.12)
    with open(CLEAN, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2)
    print(f" Данные преобразованы и записаны в {CLEAN}")


def load_data(**context):
    print(" START load_data")
    if not os.path.exists(CLEAN):
        raise AirflowFailException(f"Файл не найден: {CLEAN}")
    with open(CLEAN, 'r', encoding='utf-8') as f:
        data = json.load(f)
    print(f" Обработано {len(data)} строк. Дата запуска: {context['ds']}")


default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(seconds=60)
}

with DAG(
    dag_id='etl_local_to_local_dag',
    default_args=default_args,
    description='Простой ETL-пайплайн (local JSON → local JSON)',
    schedule_interval='0 5 * * 1,2,5',  # Пн,Вт,Пт в 5:00 утра
    start_date=datetime(2025, 11, 2),
    catchup=False
) as dag:

    extract = PythonOperator(
        task_id='extract_raw_data',
        python_callable=extract_raw_data
    )

    transform = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id='load_data',
        python_callable=load_data,
        provide_context=True
    )

    extract >> transform >> load
