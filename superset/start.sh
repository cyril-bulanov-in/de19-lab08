#!/bin/bash
# Запуск Superset. Все шаги повторяемые: перезапуск контейнера ничего не ломает.
set -e

# база метаданных (SQLite в томе superset_home), роли и админ
superset db upgrade
superset fab create-admin \
    --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
    --firstname admin --lastname admin --email admin@example.com || true
superset init

# подключение к ClickHouse: пароль берется из .env и в репозиторий не попадает
superset set-database-uri --database_name lab08 \
    --uri "clickhousedb://${LAB08_CH_USER}:${LAB08_CH_PASSWORD}@clickhouse:8123/lab08"

# веб-сервер (стандартный скрипт образа)
exec /app/docker/entrypoints/run-server.sh
