# Образ Airflow для lab08: Airflow + Cosmos + dbt-clickhouse, внутри DAG'и и dbt-проект.
# Собирать из корня репозитория: docker build -f airflow/Dockerfile .
FROM apache/airflow:2.9.2-python3.10

USER airflow

# dbt — в отдельном venv, чтобы его зависимости не конфликтовали с Airflow (так советует Cosmos)
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
        dbt-core==1.10.23 \
        dbt-clickhouse==1.10.3

# Cosmos и клиент ClickHouse — в окружение Airflow; версию Airflow фиксируем, чтобы pip ее не обновил
RUN pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "astronomer-cosmos>=1.8,<2" \
        clickhouse-connect

# Настройка только через переменные окружения, без airflow.cfg (как в lab06)
ENV AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DEFAULT_TIMEZONE=utc \
    AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE=UTC \
    LAB08_DBT_PROJECT_DIR=/opt/airflow/dbt/lab08_dbt \
    LAB08_DBT_EXECUTABLE=/opt/airflow/dbt_venv/bin/dbt

COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/
COPY --chown=airflow:root dbt/lab08_dbt/ /opt/airflow/dbt/lab08_dbt/

CMD ["standalone"]
