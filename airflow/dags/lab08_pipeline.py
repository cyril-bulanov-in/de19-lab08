"""Lab 8: каждые 10 минут загружает новые данные из S3 в staging и пересобирает ядро в dbt."""
import os
from datetime import datetime
from pathlib import Path

import clickhouse_connect
from airflow import DAG
from airflow.operators.python import PythonOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import TestBehavior

SQL_FILE = Path(__file__).parent / "sql" / "load_staging.sql"
DBT_DIR = os.environ["LAB08_DBT_PROJECT_DIR"]
DBT_EXE = os.environ["LAB08_DBT_EXECUTABLE"]
KINDS = ("transactions", "cancellations", "exchange_rates", "users", "test_users", "promo_codes")


def load_staging():
    """Грузит из S3 в staging файлы, которые не сходятся по размеру: новые, недогруженные, измененные."""
    client = clickhouse_connect.get_client(
        host=os.environ["LAB08_CH_HOST"],
        port=int(os.environ["LAB08_CH_HTTP_PORT"]),
        username=os.environ["LAB08_CH_USER"],
        password=os.environ["LAB08_CH_PASSWORD"],
        # при первой загрузке в запрос подставляются тысячи путей
        settings={"max_query_size": 50_000_000},
    )

    # Для начала соберем все файлы, которые надо перезагрузить
    # Логичнее конечно было бы определить список таковых через sql-конструкцию where
    # вместо not is_synced, но она почему-то у клика 26.9 грохается (SIZES_OF_COLUMNS_DOESNT_MATCH)
    # поэтому фильтруем здесь
    rows = client.query("SELECT kind, path, is_synced FROM lab08.v_s3_files SETTINGS s3_skip_empty_files = 0")
    todo = {kind: [] for kind in KINDS}
    for kind, path, is_synced in rows.result_rows:
        if kind in todo and not is_synced:
            todo[kind].append(path)
    print("файлов к загрузке:", {kind: len(paths) for kind, paths in todo.items()})

    # А тут перезагружаем те файлы, которые надо перезагрузить
    for statement in SQL_FILE.read_text().split(";"):
        code = "\n".join(line for line in statement.splitlines() if not line.strip().startswith("--")).strip()
        if not code:
            continue
        kind = next(k for k in KINDS if f"%({k})s" in code)
        if todo[kind]:
            print(code.splitlines()[0])
            client.command(code, parameters={kind: tuple(todo[kind])})


with DAG(
    dag_id="lab08_pipeline",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 12, 1),
    # прогоны не накладываются: пока идет текущий, следующий не запускается. Пропущенные
    # за это время интервалы не догоняются (catchup=False), после окончания стартует один
    # прогон. Данные не теряются: загрузка сверяет S3 со staging, а не берет окно времени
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
        # модель и ее тесты — одна задача (dbt build): dbt запускается вдвое реже,
        # а в гриде по-прежнему видно каждую модель
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD),
    )

    load >> dbt
