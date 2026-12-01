-- =============================================================================
-- Проверка staging: полная загрузка всех данных из S3 через таблицы src_*
-- Запускать после 00_sources.sql и 01_staging.sql (staging пустой)
-- =============================================================================

-- 1. Загрузка всего. Слот и день берем из пути к файлу
INSERT INTO lab08.stg_transactions (raw, source, slot, source_ref)
SELECT
    line, 's3',
    toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' ',
                      replaceAll(extract(_path, 'slot=([0-9]{2}-[0-9]{2})'), '-', ':'), ':00'), 'UTC'),
    _path
FROM lab08.src_transactions;

INSERT INTO lab08.stg_cancellations (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_cancellations;

INSERT INTO lab08.stg_exchange_rates (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_exchange_rates;

INSERT INTO lab08.stg_users      (raw, source_ref) SELECT line, _path FROM lab08.src_users;
INSERT INTO lab08.stg_test_users (raw, source_ref) SELECT line, _path FROM lab08.src_test_users;
INSERT INTO lab08.stg_promo_codes(raw, source_ref) SELECT line, _path FROM lab08.src_promo_codes;

-- 2. Транзакции. Ждем: rows 13734, slots 994, days 7, json_ok_0 = 0,
--    created_out_of_slot = 0, user_null ~5%, amount_neg ~10%
SELECT
    count()                                                               AS rows,
    uniqExact(slot)                                                       AS slots,
    uniqExact(toDate(slot))                                               AS days,
    countIf(json_ok = 0)                                                  AS json_ok_0,
    countIf(created_at < slot OR created_at >= slot + INTERVAL 10 MINUTE) AS created_out_of_slot,
    round(countIf(user_id IS NULL) / count() * 100, 1)                    AS user_null_pct,
    round(countIf(amount < 0) / count() * 100, 1)                         AS amount_neg_pct,
    countIf(promo_code_id IS NOT NULL)                                    AS with_promo
FROM lab08.stg_transactions;

SELECT transaction_id, user_id, user_uuid, amount, currency, transaction_type,
       promo_code_id, status, created_at, slot, source_ref
FROM lab08.stg_transactions
LIMIT 5;

-- 3. Отмены: ждем rows 615, cancelled_null = 0, дни 16–23 ноября
SELECT count() AS rows, countIf(cancelled_at IS NULL) AS cancelled_null,
       min(cancelled_at), max(cancelled_at),
       countIf(toDate(cancelled_at) != toDate(slot)) AS day_mismatch   -- ждем 0
FROM lab08.stg_cancellations;

-- 4. Курсы: ждем 16 строк, без NULL
SELECT count() AS rows, countIf(rate_ts IS NULL OR rate_tgrk_punk IS NULL OR rate_tgrk_rub IS NULL) AS nulls,
       min(rate_ts), max(rate_ts)
FROM lab08.stg_exchange_rates;

-- 5. Справочники: ждем users 1100, test 100, test_users 100, promo 10 без NULL в сроке
SELECT count() AS users, countIf(is_test_user = 1) AS test FROM lab08.stg_users;
SELECT count() AS test_users FROM lab08.stg_test_users;
SELECT promo_code_id, code, max_uses, expiry_date FROM lab08.stg_promo_codes ORDER BY promo_code_id;

-- 6. Повторная полная загрузка транзакций не должна давать дублей при чтении с FINAL
INSERT INTO lab08.stg_transactions (raw, source, slot, source_ref)
SELECT
    line, 's3',
    toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' ',
                      replaceAll(extract(_path, 'slot=([0-9]{2}-[0-9]{2})'), '-', ':'), ':00'), 'UTC'),
    _path
FROM lab08.src_transactions;

SELECT
    (SELECT count() FROM lab08.stg_transactions)       AS physical_rows,  -- 27468, пока не прошло слияние
    (SELECT count() FROM lab08.stg_transactions FINAL) AS rows_final;     -- 13734
