# de19-lab08: транзакционная аналитика

Дипломный проект курса Data Engineer (NPL, поток 19). Пайплайн забирает транзакции из S3 (батч, раз в 10 минут) и Kafka (поток), складывает в ClickHouse, считает метрики и показывает дашборд.

> Черновик. Готовы: требования, staging, черновик ядра в dbt, сборка образа Airflow.

## Стек

| Слой | Инструмент |
|---|---|
| Хранилище | ClickHouse |
| Оркестрация | Airflow (+ Cosmos для dbt) |
| Трансформации | dbt (dbt-clickhouse) |
| Дашборд | Superset (позже) |
| Демо-источник S3 | MinIO с данными сэмпла |

## Запуск

```bash
cp .env.example .env        # заполнить пароли
docker compose up -d
```

| Сервис | Адрес |
|---|---|
| ClickHouse | http://localhost:18123/play |
| MinIO (консоль) | http://localhost:19011 |
| Airflow | http://localhost:18081 |

По умолчанию источник S3 — MinIO внутри стека с данными сэмпла. Для боевого бакета поменять `LAB08_S3_URL` в `.env`.

Образ Airflow собирается GitHub Actions при каждом push в `main` и лежит в GHCR (`ghcr.io/cyril-bulanov-in/de19-lab08-airflow`). Пакет приватный:

```bash
echo <PAT с read:packages> | docker login ghcr.io -u <логин> --password-stdin
```

Собрать локально вместо GHCR: `docker compose build airflow`.

## Как вносить изменения на сервере

Папки с DAG'ами и проектом dbt примонтированы в контейнер Airflow, поэтому код обновляется через `git pull`, без пересборки образа.

- **Правка DAG'а или моделей dbt** — `git pull` в момент, когда не идет ни один прогон. Новая логика моделей действует на пересчитываемые дни (сегодня, вчера и дни с новыми данными).
- **Изменение схемы таблиц** (SQL в `sql/`), **изменение колонок инкрементальных моделей** или **полный пересчет** — только на паузе DAG'а:
  1. `docker compose exec airflow airflow dags pause lab08_pipeline`
  2. Дождаться, пока в гриде Airflow не останется работающих прогонов: пауза не останавливает уже идущий прогон.
  3. `git pull` и нужное действие.
  4. `docker compose exec airflow airflow dags unpause lab08_pipeline`

Прогоны DAG'а между собой не пересекаются (`max_active_runs=1`), а ручные действия Airflow не видит. Пересоздание таблицы staging посреди загрузки теряет загружаемые строки до следующего прогона.

Стрим из Kafka пишет в те же таблицы staging через материализованные представления. После пересоздания staging (`sql/01_staging.sql`) заново применить `sql/02_kafka.sql`: чтение продолжится с сохраненного в Kafka смещения.

Полный пересчет dbt — после изменения логики моделей, справочников или колонок инкрементальных моделей:

```bash
docker compose exec airflow bash -c "cd /opt/airflow/dbt/lab08_dbt && /opt/airflow/dbt_venv/bin/dbt run --full-refresh --target-path /tmp/dbt_target --log-path /tmp/dbt_logs"
```

## Слои данных

```
S3 / MinIO ──> src_*  (внешние таблицы, ничего не хранят)
                 │
Kafka ───────────┴──> stg_*  (сырые строки + разобранные колонки, S3 и Kafka вместе)
                        │
                        └──> dbt: int_* ──> core_*  (ядро: правила бизнес-требований)
                                              │
                                              └──> витрины ──> Superset
```

## Структура

| Папка | Что внутри |
|---|---|
| `docs/` | Бизнес-требования, ТЗ, нефункциональные требования |
| `sql/` | DDL `src_*` и `stg_*`, загрузка и проверки staging |
| `dbt/lab08_dbt/` | dbt-проект: ядро (черновик) |
| `airflow/` | Dockerfile образа Airflow и DAG'и |
| `clickhouse/initdb/` | Создание таблиц при первом старте ClickHouse |
| `tools/` | `split_sample.py` — раскладывает сэмпл по структуре бакета |
| `data/sample/` | Сэмпл курса |
