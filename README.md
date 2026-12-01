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
