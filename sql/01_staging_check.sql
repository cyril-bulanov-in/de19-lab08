-- =============================================================================
-- Проверка заполнения staging. Только чтение, можно запускать сколько угодно раз.
-- Одна таблица результатов: test | expected | actual | ok (1 = все хорошо)
-- =============================================================================

SELECT * FROM
(
    -- 1. Источник против staging: строк в S3 столько же, сколько в stg (без дублей)
    SELECT 'src = stg: transactions' AS test,
           toString((SELECT count() FROM lab08.src_transactions)) AS expected,
           toString((SELECT count() FROM lab08.stg_transactions FINAL)) AS actual,
           expected = actual AS ok
    UNION ALL
    SELECT 'src = stg: cancellations' AS test,
           toString((SELECT count() FROM lab08.src_cancellations)) AS expected,
           toString((SELECT count() FROM lab08.stg_cancellations FINAL)) AS actual,
           expected = actual AS ok
    UNION ALL
    SELECT 'src = stg: exchange_rates' AS test,
           toString((SELECT count() FROM lab08.src_exchange_rates)) AS expected,
           toString((SELECT count() FROM lab08.stg_exchange_rates FINAL)) AS actual,
           expected = actual AS ok
    UNION ALL
    SELECT 'src = stg: users' AS test,
           toString((SELECT count() FROM lab08.src_users)) AS expected,
           toString((SELECT count() FROM lab08.stg_users FINAL)) AS actual,
           expected = actual AS ok
    UNION ALL
    SELECT 'src = stg: test_users' AS test,
           toString((SELECT count() FROM lab08.src_test_users)) AS expected,
           toString((SELECT count() FROM lab08.stg_test_users FINAL)) AS actual,
           expected = actual AS ok
    UNION ALL
    SELECT 'src = stg: promo_codes' AS test,
           toString((SELECT count() FROM lab08.src_promo_codes)) AS expected,
           toString((SELECT count() FROM lab08.stg_promo_codes FINAL)) AS actual,
           expected = actual AS ok

    -- 2. Разбор: не-JSON строк и пустых обязательных полей быть не должно
    UNION ALL
    SELECT 'transactions: not JSON' AS test, '0' AS expected,
           toString(countIf(json_ok = 0)) AS actual, actual = '0' AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'transactions: NULL in id/amount/currency/type/status/created_at' AS test, '0' AS expected,
           toString(countIf(transaction_id IS NULL OR amount IS NULL OR currency IS NULL
                            OR transaction_type IS NULL OR status IS NULL OR created_at IS NULL)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'cancellations: not JSON or NULL in id/cancelled_at/refund' AS test, '0' AS expected,
           toString(countIf(json_ok = 0 OR cancellation_id IS NULL OR original_transaction_id IS NULL
                            OR cancelled_at IS NULL OR refund_amount IS NULL)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_cancellations FINAL
    UNION ALL
    SELECT 'exchange_rates: not JSON or NULL in ts/rates' AS test, '0' AS expected,
           toString(countIf(json_ok = 0 OR rate_ts IS NULL OR rate_tgrk_punk IS NULL OR rate_tgrk_rub IS NULL)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_exchange_rates FINAL
    UNION ALL
    SELECT 'users: not JSON or NULL in id/uuid/is_test' AS test, '0' AS expected,
           toString(countIf(json_ok = 0 OR user_id IS NULL OR user_uuid IS NULL OR is_test_user IS NULL)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_users FINAL
    UNION ALL
    SELECT 'promo_codes: not JSON or NULL in id/max_uses/expiry' AS test, '0' AS expected,
           toString(countIf(json_ok = 0 OR promo_code_id IS NULL OR max_uses IS NULL OR expiry_date IS NULL)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_promo_codes FINAL

    -- 3. Слот и день, взятые из пути к файлу, совпадают со временем внутри записи
    UNION ALL
    SELECT 'transactions: created_at outside its slot' AS test, '0' AS expected,
           toString(countIf(created_at < slot OR created_at >= slot + INTERVAL 10 MINUTE)) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'cancellations: cancelled_at not on file day' AS test, '0' AS expected,
           toString(countIf(toDate(cancelled_at) != toDate(slot))) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_cancellations FINAL
    UNION ALL
    SELECT 'exchange_rates: rate_ts not on file day' AS test, '0' AS expected,
           toString(countIf(toDate(rate_ts) != toDate(slot))) AS actual,
           actual = '0' AS ok
    FROM lab08.stg_exchange_rates FINAL

    -- 4. Сверка с итогами разведки данных по сэмплу
    UNION ALL
    SELECT 'transactions: slots / days' AS test, '994 / 7' AS expected,
           concat(toString(uniqExact(slot)), ' / ', toString(uniqExact(toDate(slot)))) AS actual,
           actual = expected AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'transactions: empty user_id, %' AS test, '4..6' AS expected,
           toString(round(countIf(user_id IS NULL) / count() * 100, 1)) AS actual,
           toFloat64(actual) BETWEEN 4 AND 6 AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'transactions: amount < 0, %' AS test, '8..12' AS expected,
           toString(round(countIf(amount < 0) / count() * 100, 1)) AS actual,
           toFloat64(actual) BETWEEN 8 AND 12 AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'transactions: failed, %' AS test, '8..12' AS expected,
           toString(round(countIf(status = 'failed') / count() * 100, 1)) AS actual,
           toFloat64(actual) BETWEEN 8 AND 12 AS ok
    FROM lab08.stg_transactions FINAL
    UNION ALL
    SELECT 'users: total / test' AS test, '1100 / 100' AS expected,
           concat(toString(count()), ' / ', toString(countIf(is_test_user = 1))) AS actual,
           actual = expected AS ok
    FROM lab08.stg_users FINAL
    UNION ALL
    SELECT 'cancellations: days (16..23 Nov)' AS test, '8' AS expected,
           toString(uniqExact(toDate(slot))) AS actual,
           actual = expected AS ok
    FROM lab08.stg_cancellations FINAL
)
ORDER BY ok, test
FORMAT PrettyCompactMonoBlock;

-- 5. Справочно: сколько строк лежит физически, до фоновых слияний
SELECT
    (SELECT count() FROM lab08.stg_transactions)       AS tx_physical,
    (SELECT count() FROM lab08.stg_transactions FINAL) AS tx_final;
