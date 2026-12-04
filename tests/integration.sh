#!/usr/bin/env bash
# Интеграционный тест стека в демо-режиме (MinIO с сэмплом, без Kafka). Запускается в CI
# (.github/workflows/ci.yml) из корня репозитория, когда стек уже поднят:
#   docker compose --profile demo up ...   (см. ci.yml)
#   bash tests/integration.sh
# Проверяет:
#   1. первый прогон DAG'а успешен;
#   2. в staging ровно столько строк, сколько в файлах сэмпла, все файлы бакета сходятся по байтам;
#   3. число транзакций совпадает во всех слоях, ключ витрины уникален;
#   4. в проверках качества нет FAIL;
#   5. Superset поднялся и дашборд импортирован;
#   6. идемпотентность: второй прогон ничего не загружает и не меняет цифры.
set -euo pipefail

set -a; source .env; set +a
SAMPLE=data/sample

ch() { docker compose exec -T clickhouse clickhouse-client --user "$LAB08_CH_USER" --password "$LAB08_CH_PASSWORD" --query "$1"; }
fail() { echo "FAIL: $*"; exit 1; }
ok() { echo "OK: $*"; }
lines() { grep -c '' "$1"; }

# --- прогоны DAG'а ----------------------------------------------------------------

# строки прогонов DAG'а: в выводе CLI это строки, которые начинаются с имени DAG'а
# (служебные сообщения Airflow начинаются с даты в скобках). Пока DAG не разобран — пусто
dag_runs() {
    docker compose exec -T airflow airflow dags list-runs -d lab08_pipeline -o plain 2>/dev/null \
        | grep -E '^ *lab08_pipeline ' || true
}
# сколько прогонов в состоянии $1 среди строк $2
count_state() { grep -cw "$1" <<<"$2" || true; }

# ждем, пока успешных прогонов станет не меньше $1 и не останется работающих; упавший прогон — сразу ошибка
wait_runs() {
    local need=$1 deadline=$((SECONDS + 1500)) runs failed done_ active
    while (( SECONDS < deadline )); do
        runs=$(dag_runs)
        failed=$(count_state failed "$runs")
        done_=$(count_state success "$runs")
        active=$(( $(count_state running "$runs") + $(count_state queued "$runs") ))
        (( failed == 0 )) || fail "прогон DAG'а упал:
$runs"
        if (( done_ >= need && active == 0 )); then
            ok "успешных прогонов DAG'а: $done_"
            return 0
        fi
        echo "ждем прогоны: успешных $done_ из $need, работающих $active"
        sleep 15
    done
    fail "не дождались $need успешных прогонов DAG'а"
}

# снимок цифр для проверки идемпотентности: строки и время последней загрузки по таблицам staging
snapshot() {
    ch "SELECT
            (SELECT count() FROM lab08.stg_transactions),  (SELECT max(loaded_at) FROM lab08.stg_transactions),
            (SELECT count() FROM lab08.stg_cancellations), (SELECT max(loaded_at) FROM lab08.stg_cancellations),
            (SELECT count() FROM lab08.stg_exchange_rates),(SELECT max(loaded_at) FROM lab08.stg_exchange_rates),
            (SELECT count() FROM lab08.mart_transactions), (SELECT sum(cancelled_cnt) FROM lab08.mart_transactions)
        FORMAT TSV"
}

# --- 1. первый прогон -------------------------------------------------------------

wait_runs 1

# --- 2. staging против сэмпла ------------------------------------------------------

check_rows() {
    local table=$1 file=$2 where=${3:-1} expected actual
    expected=$(lines "$SAMPLE/$file")
    actual=$(ch "SELECT count() FROM lab08.$table WHERE $where")
    [[ "$actual" == "$expected" ]] || fail "$table: строк $actual, в $file $expected"
    ok "$table: $actual строк = $file"
}
check_rows stg_transactions   transactions_sample.jsonl   "source = 's3'"
check_rows stg_cancellations  cancellations_sample.jsonl  "source = 's3'"
check_rows stg_exchange_rates exchange_rates_sample.jsonl "source = 's3'"
check_rows stg_users          users.jsonl
check_rows stg_test_users     test_users.jsonl
check_rows stg_promo_codes    promo_codes.jsonl

read -r files unsynced < <(ch "SELECT countIf(kind = 'transactions'), countIf(kind != 'other' AND is_synced = 0)
                               FROM lab08.v_s3_files SETTINGS s3_skip_empty_files = 0 FORMAT TSV")
(( files > 0 )) || fail "в бакете не найдено файлов транзакций"
(( unsynced == 0 )) || fail "файлов, не сошедшихся по байтам: $unsynced"
ok "файлов транзакций в бакете: $files, все файлы сходятся по байтам"

# --- 3. слои ----------------------------------------------------------------------

read -r keys int_rows core_rows mart_rows mart_keys < <(ch "SELECT
        (SELECT uniqExact(transaction_id, created_at) FROM lab08.stg_transactions
         WHERE json_ok = 1 AND transaction_id IS NOT NULL AND created_at IS NOT NULL),
        (SELECT count() FROM lab08.int_transactions),
        (SELECT count() FROM lab08.core_transactions),
        (SELECT count() FROM lab08.mart_transactions),
        (SELECT uniqExact(tx_key) FROM lab08.mart_transactions)
    FORMAT TSV")
[[ "$int_rows" == "$keys" && "$core_rows" == "$keys" && "$mart_rows" == "$keys" && "$mart_keys" == "$keys" ]] \
    || fail "слои не сходятся: ключей в staging $keys, int $int_rows, core $core_rows, mart $mart_rows (уникальных $mart_keys)"
ok "транзакций во всех слоях: $keys"

# --- 4. проверки качества ---------------------------------------------------------

read -r days fails < <(ch "SELECT uniqExact(day), countIf(status = 'FAIL') FROM lab08.dq_daily FORMAT TSV")
(( days > 0 )) || fail "проверки качества не посчитаны"
(( fails == 0 )) || { ch "SELECT day, check_name, actual, expected FROM lab08.dq_daily WHERE status = 'FAIL'"; fail "проверок со статусом FAIL: $fails"; }
ok "проверки качества за $days дней без FAIL"

# --- 5. Superset ------------------------------------------------------------------

SUPERSET=http://localhost:${SUPERSET_UI_PORT:-18088}
deadline=$((SECONDS + 600))
until curl -fsS "$SUPERSET/health" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || fail "Superset не поднялся"
    sleep 10
done
token=$(curl -fsS "$SUPERSET/api/v1/security/login" -H 'Content-Type: application/json' \
        -d "{\"username\": \"$SUPERSET_ADMIN_USER\", \"password\": \"$SUPERSET_ADMIN_PASSWORD\", \"provider\": \"db\", \"refresh\": false}" \
        | jq -r .access_token)
titles=$(curl -fsS "$SUPERSET/api/v1/dashboard/" -H "Authorization: Bearer $token" | jq -r '.result[].dashboard_title')
for title in 'Lab 08' 'Lab 08 Pulse'; do
    grep -qxF "$title" <<<"$titles" || fail "дашборд '$title' не импортирован, есть: $titles"
done
ok "Superset работает, дашборды 'Lab 08' и 'Lab 08 Pulse' импортированы"

# --- 6. идемпотентность -----------------------------------------------------------

before=$(snapshot)
done_before=$(count_state success "$(dag_runs)")
docker compose exec -T airflow airflow dags trigger lab08_pipeline >/dev/null 2>&1
sleep 5
wait_runs $((done_before + 1))
after=$(snapshot)
[[ "$before" == "$after" ]] || fail "второй прогон изменил данные:
до:    $before
после: $after"
ok "второй прогон ничего не загрузил и не изменил цифры"

echo "Интеграционный тест пройден"
