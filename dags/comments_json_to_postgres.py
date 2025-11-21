from airflow import DAG
from airflow.decorators import task
from airflow.sensors.python import PythonSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import os
import requests
import json
from pathlib import Path

# Настройки DAG
default_args = {
    "owner": "student",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

JSON_URL = "https://jsonplaceholder.typicode.com/comments"
FILE_PATH = "/opt/airflow/dags/files/comments.json"

with DAG(
    dag_id="comments_json_to_postgres",
    schedule_interval="@daily",
    start_date=datetime(2025, 11, 3),
    catchup=False,
    default_args=default_args,
    description="ETL: Download JSON, wait, create table, parse and load to Postgres",
) as dag:

    # СКАЧИВАНИЕ JSON
    @task()
    def download_json():
        Path("/opt/airflow/dags/files").mkdir(parents=True, exist_ok=True)
        response = requests.get(JSON_URL)
        response.raise_for_status()
        with open(FILE_PATH, "w") as f:
            json.dump(response.json(), f)
        print(f" JSON saved to {FILE_PATH}")

    #  ОЖИДАНИЕ ФАЙЛА
    def _wait_for_file():
        return os.path.exists(FILE_PATH)

    wait_for_file = PythonSensor(
        task_id="wait_for_file",
        python_callable=_wait_for_file,
        poke_interval=10,
        mode="reschedule",
    )

    # СОЗДАНИЕ ТАБЛИЦЫ
    @task()
    def create_table():
        hook = PostgresHook(postgres_conn_id="postgres_default")
        create_sql = """
        CREATE TABLE IF NOT EXISTS comments (
            id INTEGER PRIMARY KEY,
            post_id INTEGER,
            name TEXT,
            email TEXT,
            body TEXT
        );
        """
        hook.run(create_sql)
        print(" Table 'comments' created or already exists")

    # ПАРСИНГ JSON
    @task(multiple_outputs=True)
    def parse_json():
        with open(FILE_PATH, "r") as f:
            data = json.load(f)
        print(f" Parsed {len(data)} records from JSON")
        return {"count": len(data), "source": JSON_URL, "data": data}

    # ЗАГРУЗКА В POSTGRES
    @task()
    def load_to_postgres(count: int, data: list):
        if count == 0:
            print("️ No data to load.")
            return
        hook = PostgresHook(postgres_conn_id="postgres_default")
        conn = hook.get_conn()
        cursor = conn.cursor()
        for record in data:
            cursor.execute("""
                INSERT INTO comments (id, post_id, name, email, body)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (record["id"], record["postId"], record["name"], record["email"], record["body"]))
        conn.commit()
        cursor.close()
        conn.close()
        print(f" Inserted {count} records into 'comments'")

    # Последовательность выполнения
    downloaded = download_json()
    created = create_table()
    parsed = parse_json()

    downloaded >> wait_for_file >> created >> parsed >> load_to_postgres(parsed["count"], parsed["data"])
