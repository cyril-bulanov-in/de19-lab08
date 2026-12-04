-- Загрузка S3 -> staging. Выполняется DAG'ом lab08_pipeline каждые 10 минут.
-- Внимание: точка с запятой — разделитель запросов, в комментариях ее не ставить.
--
-- Одно правило для всех файлов: файл нужно (пере)загрузить, если его размер в S3
-- не совпадает с числом загруженных из него байт (view v_s3_files, is_synced = 0).
-- Так ловятся новые файлы, загруженные не полностью и измененные после загрузки.
--
-- Списки таких файлов загрузчик (lab08_pipeline.py) получает из v_s3_files одним запросом
-- и подставляет вместо %(вид)s. Если файлов этого вида нет, запросы вида пропускаются.
-- Для каждого вида: сначала удаляем старые строки файлов, если были, потом грузим файлы целиком.

-- Транзакции: слот — из пути файла
DELETE FROM lab08.stg_transactions
WHERE source = 's3' AND source_ref IN %(transactions)s;

INSERT INTO lab08.stg_transactions (raw, source, slot, source_ref)
SELECT
    line, 's3',
    toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' ',
                      replaceAll(extract(_path, 'slot=([0-9]{2}-[0-9]{2})'), '-', ':'), ':00'), 'UTC'),
    _path
FROM lab08.src_transactions
WHERE _path IN %(transactions)s;

-- Отмены: дневной файл дописывается в течение дня, его размер меняется, и он перезагружается
DELETE FROM lab08.stg_cancellations
WHERE source = 's3' AND source_ref IN %(cancellations)s;

INSERT INTO lab08.stg_cancellations (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_cancellations
WHERE _path IN %(cancellations)s;

-- Курсы: так же, как отмены
DELETE FROM lab08.stg_exchange_rates
WHERE source = 's3' AND source_ref IN %(exchange_rates)s;

INSERT INTO lab08.stg_exchange_rates (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_exchange_rates
WHERE _path IN %(exchange_rates)s;

-- Справочники: то же правило, обычно загружаются один раз
DELETE FROM lab08.stg_users WHERE source_ref IN %(users)s;

INSERT INTO lab08.stg_users (raw, source_ref)
SELECT line, _path FROM lab08.src_users WHERE _path IN %(users)s;

DELETE FROM lab08.stg_test_users WHERE source_ref IN %(test_users)s;

INSERT INTO lab08.stg_test_users (raw, source_ref)
SELECT line, _path FROM lab08.src_test_users WHERE _path IN %(test_users)s;

DELETE FROM lab08.stg_promo_codes WHERE source_ref IN %(promo_codes)s;

INSERT INTO lab08.stg_promo_codes (raw, source_ref)
SELECT line, _path FROM lab08.src_promo_codes WHERE _path IN %(promo_codes)s;
