from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

import requests
from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.decorators import task



# Константы и настройки
FILES_DIR = Path("/opt/airflow/dags/files")
FILES_DIR.mkdir(parents=True, exist_ok=True)

# URL для загрузки данных
URL_POSTS = "https://jsonplaceholder.typicode.com/posts"
URL_COMMENTS = "https://jsonplaceholder.typicode.com/comments"

# Пути для JSON-файлов
PATH_POSTS = FILES_DIR / "posts.json"
PATH_COMMENTS = FILES_DIR / "comments.json"

PG_CONN_ID = "postgres_default"

# Аргументы DAG по умолчанию
DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=60),
}



# Вспомогательные функции
def _download_json(url: str, dst_path: Path) -> None:
    """Скачивает JSON по URL и сохраняет его на диск."""
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    with dst_path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    logging.info(f" Файл сохранён: {dst_path}")
    # устанавливаем права для Airflow
    dst_path.chmod(0o644)


def _read_json(path: Path) -> Any:
    """Читает JSON-файл и возвращает Python-объект."""
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _words_count(text: str) -> int:
    """Подсчитывает количество слов в тексте."""
    return len([w for w in text.split() if w.strip()])


def _ensure_tables_sql() -> str:
    """SQL-команды для создания всех таблиц."""
    return """
    -- Временные таблицы (staging)
    CREATE TABLE IF NOT EXISTS stg_posts (
        id SERIAL PRIMARY KEY,
        post_id INT UNIQUE,
        title TEXT,
        body TEXT,
        title_len INT,
        body_len INT,
        words_count_in_body INT
    );

    CREATE TABLE IF NOT EXISTS stg_comments (
        id SERIAL PRIMARY KEY,
        comment_id INT UNIQUE,
        post_id INT,
        name TEXT,
        email TEXT,
        body TEXT,
        title_len INT,
        body_len INT,
        words_count_in_body INT
    );

    -- Финальные таблицы
    CREATE TABLE IF NOT EXISTS fact_post_comments (
        id SERIAL PRIMARY KEY,
        post_id INT UNIQUE,
        post_title TEXT,
        comments_count INT,
        avg_comment_len NUMERIC
    );

    CREATE TABLE IF NOT EXISTS dq_missed_post_comments (
        id SERIAL PRIMARY KEY,
        comment_id INT UNIQUE,
        post_id INT,
        email TEXT,
        body TEXT
    );

    CREATE TABLE IF NOT EXISTS users (
        user_id INT UNIQUE,
        created_posts_cnt INT
    );
    """


def _insert_many(hook: PostgresHook, sql: str, rows: Iterable[Tuple[Any, ...]]) -> None:
    #Безопасная вставка данных пачками с откатом при ошибке
    if not rows:
        return
    conn = hook.get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, list(rows))
        conn.commit()
    except Exception as exc:
        conn.rollback()
        raise exc
    finally:
        conn.close()


# DAG
with DAG(
    dag_id="comments_etl",
    default_args=DEFAULT_ARGS,
    description="ETL: загрузка JSON (posts, comments) → PostgreSQL",
    start_date=datetime(2025, 11, 1),
    schedule_interval="@daily",
    catchup=False,
    params={
        "drop_staging": Param(False, type="boolean", title="Удалять staging-таблицы после выполнения"),
    },
    tags=["jsonplaceholder", "etl"],
) as dag:

    # 1. Скачиваем JSON-файлы
    @task(task_id="download_posts")
    def download_posts() -> str:
        _download_json(URL_POSTS, PATH_POSTS)
        return str(PATH_POSTS)

    @task(task_id="download_comments")
    def download_comments() -> str:
        _download_json(URL_COMMENTS, PATH_COMMENTS)
        return str(PATH_COMMENTS)

    # 2. Проверяем что файлы появились 
    @task(task_id="wait_posts_file")
    def wait_posts_file() -> None:
        #Ждём появления posts.json
        for i in range(60):
            if PATH_POSTS.exists() and PATH_POSTS.stat().st_size > 0:
                logging.info(" Найден файл posts.json.")
                return
            time.sleep(5)
        raise FileNotFoundError(" Файл posts.json не найден.")

    @task(task_id="wait_comments_file")
    def wait_comments_file() -> None:
        #Ждём появления comments.json
        for i in range(60):
            if PATH_COMMENTS.exists() and PATH_COMMENTS.stat().st_size > 0:
                logging.info(" Найден файл comments.json.")
                return
            time.sleep(5)
        raise FileNotFoundError(" Файл comments.json не найден")

    # 3. Проверяем что файлы не пустые
    @task(task_id="validate_posts_not_empty")
    def validate_posts_not_empty() -> Dict[str, int]:
        if not PATH_POSTS.exists() or PATH_POSTS.stat().st_size == 0:
            raise FileNotFoundError("posts.json отсутствует или пуст.")
        data = _read_json(PATH_POSTS)
        if not isinstance(data, list) or not data:
            raise ValueError("posts.json не содержит список записей.")
        return {"count": len(data)}

    @task(task_id="validate_comments_not_empty")
    def validate_comments_not_empty() -> Dict[str, int]:
        if not PATH_COMMENTS.exists() or PATH_COMMENTS.stat().st_size == 0:
            raise FileNotFoundError("comments.json отсутствует или пуст.")
        data = _read_json(PATH_COMMENTS)
        if not isinstance(data, list) or not data:
            raise ValueError("comments.json не содержит список записей.")
        return {"count": len(data)}

    # 4. Парсим в схему
    @task(task_id="parse_both_to_schema")
    def parse_both_to_schema() -> Dict[str, Any]:
        posts_raw = _read_json(PATH_POSTS)
        comments_raw = _read_json(PATH_COMMENTS)
        result = {
            "posts": {"count": len(posts_raw), "data": posts_raw},
            "comments": {"count": len(comments_raw), "data": comments_raw},
        }
        logging.info(f" Загружено: posts={len(posts_raw)}, comments={len(comments_raw)}")
        return result

    # 5. Создаём таблицы
    create_tables = PostgresOperator(
        task_id="create_tables",
        postgres_conn_id=PG_CONN_ID,
        sql=_ensure_tables_sql(),
    )

    # 6. Загружаем данные в STAGING
    @task(task_id="load_staging")
    def load_staging() -> None:
        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        posts = _read_json(PATH_POSTS)
        comments = _read_json(PATH_COMMENTS)

        post_rows = [
            (p["id"], p.get("title", ""), p.get("body", ""), len(p.get("title", "")), len(p.get("body", "")), _words_count(p.get("body", "")))
            for p in posts
        ]
        comment_rows = [
            (c["id"], c["postId"], c.get("name", ""), c.get("email", ""), c.get("body", ""), len(c.get("name", "")), len(c.get("body", "")), _words_count(c.get("body", "")))
            for c in comments
        ]

        _insert_many(hook, """
            INSERT INTO stg_posts (post_id, title, body, title_len, body_len, words_count_in_body)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (post_id) DO NOTHING;
        """, post_rows)

        _insert_many(hook, """
            INSERT INTO stg_comments (comment_id, post_id, name, email, body, title_len, body_len, words_count_in_body)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (comment_id) DO NOTHING;
        """, comment_rows)

        logging.info(f" Загружено: posts={len(post_rows)}, comments={len(comment_rows)}")

    # 7. Создаём финальные таблицы
    @task(task_id="build_finals")
    def build_finals() -> None:
        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        conn = hook.get_conn()
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO fact_post_comments (post_id, post_title, comments_count, avg_comment_len)
                    SELECT p.post_id, p.title, COUNT(c.comment_id), AVG(c.body_len)::NUMERIC
                    FROM stg_posts p
                    LEFT JOIN stg_comments c ON c.post_id = p.post_id
                    GROUP BY p.post_id, p.title
                    ON CONFLICT (post_id) DO UPDATE
                    SET post_title = EXCLUDED.post_title,
                        comments_count = EXCLUDED.comments_count,
                        avg_comment_len = EXCLUDED.avg_comment_len;
                """)
                cur.execute("""
                    INSERT INTO dq_missed_post_comments (comment_id, post_id, email, body)
                    SELECT c.comment_id, c.post_id, c.email, c.body
                    FROM stg_comments c
                    LEFT JOIN stg_posts p ON p.post_id = c.post_id
                    WHERE p.post_id IS NULL
                    ON CONFLICT (comment_id) DO NOTHING;
                """)
                posts = _read_json(PATH_POSTS)
                counts = {}
                for p in posts:
                    uid = int(p.get("userId", 0))
                    if uid:
                        counts[uid] = counts.get(uid, 0) + 1
                rows = [(uid, cnt) for uid, cnt in counts.items()]
                _insert_many(hook, """
                    INSERT INTO users (user_id, created_posts_cnt)
                    VALUES (%s, %s)
                    ON CONFLICT (user_id) DO UPDATE
                    SET created_posts_cnt = EXCLUDED.created_posts_cnt;
                """, rows)
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()

    # 8. Лог финала
    @task(task_id="finish_log")
    def finish_log() -> None:
        logging.info(f" ETL завершён для даты {{ ds }}")

    # 9. Удаляем временные таблицы при необходимости
    drop_staging = PostgresOperator(
        task_id="drop_staging_if_param_true",
        postgres_conn_id=PG_CONN_ID,
        sql="""
        DO $$
        BEGIN
            IF {{ params.drop_staging }} THEN
                EXECUTE 'DROP TABLE IF EXISTS stg_comments';
                EXECUTE 'DROP TABLE IF EXISTS stg_posts';
            END IF;
        END $$;
        """,
    )


    # Последовательность выполнения
    p = download_posts()
    c = download_comments()

    chain(
        p, c,
        wait_posts_file(), wait_comments_file(),
        validate_posts_not_empty(), validate_comments_not_empty(),
        parse_both_to_schema(),
        create_tables,
        load_staging(),
        build_finals(),
        finish_log(),
        drop_staging,
    )
