-- Загрузка S3 -> staging. Выполняется DAG'ом lab08_pipeline каждые 10 минут.
-- Внимание: точка с запятой — разделитель запросов, в комментариях ее не ставить.

-- Транзакции: только новые файлы (путь еще не встречался в staging)
INSERT INTO lab08.stg_transactions (raw, source, slot, source_ref)
SELECT
    line, 's3',
    toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' ',
                      replaceAll(extract(_path, 'slot=([0-9]{2}-[0-9]{2})'), '-', ':'), ':00'), 'UTC'),
    _path
FROM lab08.src_transactions
WHERE _path NOT IN (SELECT DISTINCT source_ref FROM lab08.stg_transactions WHERE source = 's3');

-- Отмены и курсы: дневные файлы могут дописываться, поэтому перечитываем целиком.
-- Файлы крошечные, повторы схлопывает ReplacingMergeTree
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

-- Справочники: загружаются один раз, только если таблица пустая
INSERT INTO lab08.stg_users (raw, source_ref)
SELECT line, _path FROM lab08.src_users
WHERE (SELECT count() FROM lab08.stg_users) = 0;

INSERT INTO lab08.stg_test_users (raw, source_ref)
SELECT line, _path FROM lab08.src_test_users
WHERE (SELECT count() FROM lab08.stg_test_users) = 0;

INSERT INTO lab08.stg_promo_codes (raw, source_ref)
SELECT line, _path FROM lab08.src_promo_codes
WHERE (SELECT count() FROM lab08.stg_promo_codes) = 0;
