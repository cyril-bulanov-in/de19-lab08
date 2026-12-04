#!/bin/bash
# Выполняется образом ClickHouse один раз, при первом старте с пустым томом.
# Создает таблицы src_* (смотрят в S3) и stg_* (хранят данные). Адрес бакета — из LAB08_S3_URL.
# Если задан LAB08_KAFKA_BROKERS, подключает стрим из Kafka (02_kafka.sql).
set -euo pipefail

CH=(clickhouse client --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery)

sed "s|\${LAB08_S3_URL}|${LAB08_S3_URL}|g" /sql/00_sources.sql | "${CH[@]}"
"${CH[@]}" < /sql/01_staging.sql
echo "lab08: src_* и stg_* созданы, S3 = ${LAB08_S3_URL}"

if [ -n "${LAB08_KAFKA_BROKERS:-}" ]; then
    sed -e "s|\${LAB08_KAFKA_BROKERS}|${LAB08_KAFKA_BROKERS}|g" \
        -e "s|\${LAB08_KAFKA_TOPIC}|${LAB08_KAFKA_TOPIC}|g" \
        -e "s|\${LAB08_KAFKA_GROUP}|${LAB08_KAFKA_GROUP}|g" \
        /sql/02_kafka.sql | "${CH[@]}"
    echo "lab08: стрим из Kafka подключен, топик ${LAB08_KAFKA_TOPIC}, группа ${LAB08_KAFKA_GROUP}"
fi
