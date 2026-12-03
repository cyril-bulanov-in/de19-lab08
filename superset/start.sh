#!/bin/bash
# Запуск Superset. Все шаги повторяемые: перезапуск контейнера ничего не ломает.
set -e

# база метаданных (SQLite в томе superset_home), роли и админ
superset db upgrade
superset fab create-admin \
    --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
    --firstname admin --lastname admin --email admin@example.com || true
superset init

# дашборд из репозитория (распакованный экспорт в superset/dashboards/lab08/).
# Импорт перезаписывает объекты по UUID: источник правды — файлы, правки в UI надо экспортировать.
# В экспорте пароль замаскирован, а на чистой базе Superset без пароля не импортирует подключение.
# Поэтому собираем архив из копии и дописываем пароль из .env в копию (в репозиторий он не попадает).
# Ошибка импорта не роняет Superset: веб-интерфейс поднимется, причина будет в логе.
if [ -d /app/lab08/dashboards/lab08 ]; then
    python - <<'PY'
import json, os, pathlib, shutil
tmp = pathlib.Path('/tmp/lab08_import')
shutil.rmtree(tmp, ignore_errors=True)
shutil.copytree('/app/lab08/dashboards/lab08', tmp / 'lab08')
for f in (tmp / 'lab08' / 'databases').glob('*.yaml'):
    f.write_text(f.read_text() + 'password: ' + json.dumps(os.environ['LAB08_CH_PASSWORD']) + '\n')
shutil.make_archive('/tmp/lab08_dashboards', 'zip', tmp, 'lab08')
PY
    superset import-dashboards --path /tmp/lab08_dashboards.zip --username "$SUPERSET_ADMIN_USER" \
        || echo "lab08: импорт дашборда не удался, подробности выше"
fi

# подключение к ClickHouse: пароль берется из .env и в репозиторий не попадает
superset set-database-uri --database_name lab08 \
    --uri "clickhousedb://${LAB08_CH_USER}:${LAB08_CH_PASSWORD}@clickhouse:8123/lab08"

# веб-сервер (стандартный скрипт образа)
exec /app/docker/entrypoints/run-server.sh
