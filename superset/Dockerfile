# Superset + драйвер ClickHouse (в официальном образе его нет)
FROM apache/superset:6.1.0

USER root
RUN . /app/.venv/bin/activate && uv pip install clickhouse-connect
USER superset
