"""Lab 8: каждые 10 минут загружает новые данные из S3 в staging и пересобирает ядро в dbt."""
import os
from datetime import datetime
from pathlib import Path

import clickhouse_connect
from airflow import DAG
from airflow.operators.python import PythonOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig

SQL_FILE = Path(__file__).parent / "sql" / "load_staging.sql"
DBT_DIR = os.environ["LAB08_DBT_PROJECT_DIR"]
DBT_EXE = os.environ["LAB08_DBT_EXECUTABLE"]


def load_staging():
    """Выполняет запросы из load_staging.sql по одному и пишет в лог, сколько файлов загрузили."""
    client = clickhouse_connect.get_client(
        host=os.environ["LAB08_CH_HOST"],
        port=int(os.environ["LAB08_CH_HTTP_PORT"]),
        username=os.environ["LAB08_CH_USER"],
        password=os.environ["LAB08_CH_PASSWORD"],
        # иначе ClickHouse не видит пустые файлы S3 и сверка размеров врет
        settings={"s3_skip_empty_files": 0},
    )
    for statement in SQL_FILE.read_text().split(";"):
        code = "\n".join(line for line in statement.splitlines() if not line.strip().startswith("--")).strip()
        if code:
            print(code.splitlines()[0])
            client.command(code)
    queue = client.query("SELECT kind, count() FROM lab08.load_queue GROUP BY kind ORDER BY kind")
    print("загружено файлов:", queue.result_rows or "ничего нового")


with DAG(
    dag_id="lab08_pipeline",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
) as dag:

    load = PythonOperator(task_id="load_staging", python_callable=load_staging)

    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(DBT_DIR),
        profile_config=ProfileConfig(
            profile_name="lab08",
            target_name="dev",
            profiles_yml_filepath=f"{DBT_DIR}/profiles.yml",
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXE),
    )

    load >> dbt
