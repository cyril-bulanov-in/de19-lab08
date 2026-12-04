-- Загрузка S3 -> staging. Выполняется DAG'ом lab08_pipeline каждые 10 минут.
-- Внимание: точка с запятой — разделитель запросов, в комментариях ее не ставить.
--
-- Одно правило для всех файлов: файл нужно (пере)загрузить, если его размер в S3
-- не совпадает с числом загруженных из него байт (view v_s3_files, is_synced = 0).
-- Так ловятся новые файлы, загруженные не полностью и измененные после загрузки.
-- Порядок: 1) составляем список таких файлов один раз на прогон (load_queue)
--          2) удаляем из staging их старые строки, если были
--          3) загружаем файлы целиком.

-- 1. Список файлов на загрузку (таблица в памяти, пересоздается каждый прогон)
DROP TABLE IF EXISTS lab08.load_queue;

CREATE TABLE lab08.load_queue ENGINE = Memory AS
SELECT kind, path FROM lab08.v_s3_files WHERE is_synced = 0 AND kind != 'other';

-- 2-3. Транзакции: слот — из пути файла
DELETE FROM lab08.stg_transactions
WHERE source = 's3' AND source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'transactions');

INSERT INTO lab08.stg_transactions (raw, source, slot, source_ref)
SELECT
    line, 's3',
    toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' ',
                      replaceAll(extract(_path, 'slot=([0-9]{2}-[0-9]{2})'), '-', ':'), ':00'), 'UTC'),
    _path
FROM lab08.src_transactions
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'transactions');

-- Отмены: дневной файл дописывается в течение дня, его размер меняется, и он перезагружается
DELETE FROM lab08.stg_cancellations
WHERE source = 's3' AND source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'cancellations');

INSERT INTO lab08.stg_cancellations (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_cancellations
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'cancellations');

-- Курсы: так же, как отмены
DELETE FROM lab08.stg_exchange_rates
WHERE source = 's3' AND source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'exchange_rates');

INSERT INTO lab08.stg_exchange_rates (raw, source, slot, source_ref)
SELECT line, 's3',
       toDateTime(concat(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'), ' 00:00:00'), 'UTC'),
       _path
FROM lab08.src_exchange_rates
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'exchange_rates');

-- Справочники: то же правило, обычно загружаются один раз
DELETE FROM lab08.stg_users
WHERE source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'users');

INSERT INTO lab08.stg_users (raw, source_ref)
SELECT line, _path FROM lab08.src_users
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'users');

DELETE FROM lab08.stg_test_users
WHERE source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'test_users');

INSERT INTO lab08.stg_test_users (raw, source_ref)
SELECT line, _path FROM lab08.src_test_users
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'test_users');

DELETE FROM lab08.stg_promo_codes
WHERE source_ref IN (SELECT path FROM lab08.load_queue WHERE kind = 'promo_codes');

INSERT INTO lab08.stg_promo_codes (raw, source_ref)
SELECT line, _path FROM lab08.src_promo_codes
WHERE _path IN (SELECT path FROM lab08.load_queue WHERE kind = 'promo_codes');
