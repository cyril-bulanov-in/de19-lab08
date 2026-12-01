-- =============================================================================
-- Lab 8. Источники: таблицы, которые смотрят прямо в каталоги S3
-- =============================================================================
-- Это шаблон: адрес бакета подставляется из переменной окружения LAB08_S3_URL
-- (с завершающим слешем), чтобы переключаться между MinIO и боевым бакетом
-- без правки кода:
--   export LAB08_S3_URL='http://localhost:9010/npl-de-lab08-2026/'
--   envsubst < 00_sources.sql | clickhouse-client ... --multiquery
--
-- Таблицы данных не хранят: каждый запрос читает файлы из S3.
-- Шаблоны путей (*) требуют, чтобы бакет отдавал список файлов. MinIO отдает;
-- отдаст ли боевой бакет VK Cloud — проверим, когда его откроют.
-- Виртуальная колонка _path — путь к файлу, из него берем слот и день.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS lab08;

DROP TABLE IF EXISTS lab08.src_transactions;
DROP TABLE IF EXISTS lab08.src_cancellations;
DROP TABLE IF EXISTS lab08.src_exchange_rates;
DROP TABLE IF EXISTS lab08.src_users;
DROP TABLE IF EXISTS lab08.src_test_users;
DROP TABLE IF EXISTS lab08.src_promo_codes;

CREATE TABLE lab08.src_transactions (line String)
ENGINE = S3('${LAB08_S3_URL}batch/day=*/slot=*/transactions.jsonl', NOSIGN, 'LineAsString');

CREATE TABLE lab08.src_cancellations (line String)
ENGINE = S3('${LAB08_S3_URL}cancellations/day=*/cancellations.jsonl', NOSIGN, 'LineAsString');

CREATE TABLE lab08.src_exchange_rates (line String)
ENGINE = S3('${LAB08_S3_URL}exchange_rates/day=*/rates.jsonl', NOSIGN, 'LineAsString');

CREATE TABLE lab08.src_users (line String)
ENGINE = S3('${LAB08_S3_URL}reference/users.jsonl', NOSIGN, 'LineAsString');

CREATE TABLE lab08.src_test_users (line String)
ENGINE = S3('${LAB08_S3_URL}reference/test_users.jsonl', NOSIGN, 'LineAsString');

CREATE TABLE lab08.src_promo_codes (line String)
ENGINE = S3('${LAB08_S3_URL}reference/promo_codes.jsonl', NOSIGN, 'LineAsString');
