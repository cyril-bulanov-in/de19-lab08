#!/bin/bash
# Выполняется образом ClickHouse один раз, при первом старте с пустым томом.
# Создает таблицы src_* (смотрят в S3) и stg_* (хранят данные). Адрес бакета — из LAB08_S3_URL.
set -euo pipefail

CH=(clickhouse client --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery)

sed "s|\${LAB08_S3_URL}|${LAB08_S3_URL}|g" /sql/00_sources.sql | "${CH[@]}"
"${CH[@]}" < /sql/01_staging.sql

echo "lab08: src_* и stg_* созданы, S3 = ${LAB08_S3_URL}"
