-- =============================================================================
-- Lab 8. Staging: сырые данные из S3 и Kafka как есть + разобранные колонки
-- =============================================================================
-- Решения (обсуждены 2026-11-30):
--   * raw хранит исходную строку JSON байт в байт; разобранные колонки
--     вычисляются из raw при вставке (MATERIALIZED) и не могут с ним разойтись.
--     SELECT * их не показывает: перечисляйте колонки явно.
--   * Разбор "мягкий": мусор -> NULL, вставка не падает никогда. Флаги
--     качества ставит следующий слой. json_ok = 0 -> строка не JSON.
--   * S3 и Kafka в одних таблицах, различаются колонкой source.
--   * PARTITION BY (source, день): ReplacingMergeTree схлопывает повторы только
--     внутри партиции, поэтому строки S3 и Kafka никогда не схлопнутся между собой,
--     а перезагрузка S3 подменяет только партиции s3 и не трогает поток.
--   * ReplacingMergeTree(loaded_at) по хэшу строки: повторная загрузка файла
--     и повторы из Kafka схлопываются. Читать с FINAL.
--   * slot: начало десятиминутного слота (UTC) для транзакций,
--     начало дня для дневных файлов. Для Kafka — по времени события.
--   * source_ref: путь к файлу в S3 или "топик/партиция/смещение" для Kafka.
--   * raw_bytes = длина raw. Сумма raw_bytes + число строк по файлу должна совпасть
--     с размером файла в S3 (view v_s3_files): так видно новые, недогруженные
--     и измененные после загрузки файлы.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS lab08;

DROP VIEW IF EXISTS lab08.v_s3_files;
DROP TABLE IF EXISTS lab08.stg_transactions;
DROP TABLE IF EXISTS lab08.stg_cancellations;
DROP TABLE IF EXISTS lab08.stg_exchange_rates;
DROP TABLE IF EXISTS lab08.stg_users;
DROP TABLE IF EXISTS lab08.stg_test_users;
DROP TABLE IF EXISTS lab08.stg_promo_codes;

-- -----------------------------------------------------------------------------
-- Транзакции
-- -----------------------------------------------------------------------------
CREATE TABLE lab08.stg_transactions
(
    raw              String,
    raw_bytes        UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source           LowCardinality(String),           -- 's3' | 'kafka'
    slot             DateTime('UTC'),
    source_ref       String,
    loaded_at        DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash         UInt64 MATERIALIZED cityHash64(raw),
    json_ok          UInt8  MATERIALIZED isValidJSON(raw),

    transaction_id   Nullable(Int64)          MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'transaction_id')),
    user_id          Nullable(Int64)          MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'user_id')),      -- "" -> NULL
    user_uuid        Nullable(String)         MATERIALIZED nullIf(JSONExtractString(raw, 'user_uuid'), ''),
    amount           Nullable(Decimal(18, 2)) MATERIALIZED toDecimal64OrNull(JSONExtractRaw(raw, 'amount'), 2),
    currency         LowCardinality(Nullable(String)) MATERIALIZED nullIf(JSONExtractString(raw, 'currency'), ''),
    transaction_type LowCardinality(Nullable(String)) MATERIALIZED nullIf(JSONExtractString(raw, 'transaction_type'), ''),
    promo_code_id    Nullable(Int64)          MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'promo_code_id')), -- null -> NULL
    status           LowCardinality(Nullable(String)) MATERIALIZED nullIf(JSONExtractString(raw, 'status'), ''),
    created_at       Nullable(DateTime('UTC')) MATERIALIZED toDateTime(toInt64OrNull(JSONExtractRaw(raw, 'created_at')), 'UTC')
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY (source, toYYYYMMDD(slot))
ORDER BY (slot, row_hash);

-- -----------------------------------------------------------------------------
-- Отмены
-- -----------------------------------------------------------------------------
CREATE TABLE lab08.stg_cancellations
(
    raw                     String,
    raw_bytes               UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source                  LowCardinality(String),
    slot                    DateTime('UTC'),
    source_ref              String,
    loaded_at               DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash                UInt64 MATERIALIZED cityHash64(raw),
    json_ok                 UInt8  MATERIALIZED isValidJSON(raw),

    cancellation_id         Nullable(Int64)          MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'cancellation_id')),
    original_transaction_id Nullable(Int64)          MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'original_transaction_id')),
    reason                  LowCardinality(Nullable(String)) MATERIALIZED nullIf(JSONExtractString(raw, 'reason'), ''),
    -- "2026 Nov 16 23:04", без пояса, считаем UTC
    cancelled_at            Nullable(DateTime('UTC')) MATERIALIZED parseDateTimeOrNull(JSONExtractString(raw, 'cancelled_at'), '%Y %b %d %H:%i', 'UTC'),
    refund_amount           Nullable(Decimal(18, 2)) MATERIALIZED toDecimal64OrNull(JSONExtractRaw(raw, 'refund_amount'), 2)
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY (source, toYYYYMMDD(slot))
ORDER BY (slot, row_hash);

-- -----------------------------------------------------------------------------
-- Курсы валют
-- -----------------------------------------------------------------------------
CREATE TABLE lab08.stg_exchange_rates
(
    raw            String,
    raw_bytes      UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source         LowCardinality(String),
    slot           DateTime('UTC'),
    source_ref     String,
    loaded_at      DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash       UInt64 MATERIALIZED cityHash64(raw),
    json_ok        UInt8  MATERIALIZED isValidJSON(raw),

    update_id      Nullable(Int64)   MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'update_id')),
    rate_ts        Nullable(DateTime('UTC')) MATERIALIZED toDateTime(toInt64OrNull(JSONExtractRaw(raw, 'timestamp')), 'UTC'),
    rate_tgrk_punk Nullable(Float64) MATERIALIZED toFloat64OrNull(JSONExtractRaw(raw, 'rate_tgrk_punk')),
    rate_tgrk_rub  Nullable(Float64) MATERIALIZED toFloat64OrNull(JSONExtractRaw(raw, 'rate_tgrk_rub'))
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY (source, toYYYYMMDD(slot))
ORDER BY (slot, row_hash);

-- -----------------------------------------------------------------------------
-- Справочники: только из S3; слотов и партиций нет. Если файл справочника изменится,
-- загрузчик удалит его строки и загрузит файл заново (см. v_s3_files).
-- -----------------------------------------------------------------------------
CREATE TABLE lab08.stg_users
(
    raw          String,
    raw_bytes    UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source_ref   String,
    loaded_at    DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash     UInt64 MATERIALIZED cityHash64(raw),
    json_ok      UInt8  MATERIALIZED isValidJSON(raw),

    user_id      Nullable(Int64)  MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'user_id')),
    user_uuid    Nullable(String) MATERIALIZED nullIf(JSONExtractString(raw, 'user_uuid'), ''),
    is_test_user Nullable(UInt8)  MATERIALIZED multiIf(JSONExtractRaw(raw, 'is_test_user') = 'true', 1,
                                                       JSONExtractRaw(raw, 'is_test_user') = 'false', 0, NULL)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY row_hash;

CREATE TABLE lab08.stg_test_users
(
    raw            String,
    raw_bytes      UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source_ref     String,
    loaded_at      DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash       UInt64 MATERIALIZED cityHash64(raw),
    json_ok        UInt8  MATERIALIZED isValidJSON(raw),

    test_user_uuid Nullable(String) MATERIALIZED nullIf(JSONExtractString(raw, 'test_user_uuid'), '')
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY row_hash;

CREATE TABLE lab08.stg_promo_codes
(
    raw           String,
    raw_bytes     UInt32 MATERIALIZED length(raw),  -- для сверки с размером файла в S3
    source_ref    String,
    loaded_at     DateTime64(3, 'UTC') DEFAULT now64(3),

    row_hash      UInt64 MATERIALIZED cityHash64(raw),
    json_ok       UInt8  MATERIALIZED isValidJSON(raw),

    promo_code_id Nullable(Int64)  MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'promo_code_id')),
    code          Nullable(String) MATERIALIZED nullIf(JSONExtractString(raw, 'code'), ''),
    max_uses      Nullable(Int64)  MATERIALIZED toInt64OrNull(JSONExtractRaw(raw, 'max_uses')),
    expiry_date   Nullable(Date)   MATERIALIZED toDateOrNull(JSONExtractString(raw, 'expiry_date'))
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY row_hash;

-- -----------------------------------------------------------------------------
-- Сверка файлов S3 со staging: по каждому файлу бакета — сколько байт в S3
-- и сколько байт из него загружено (строки + переводы строк).
-- is_synced = 1: файл загружен полностью и не менялся. Иначе загрузчик его
-- (пере)загружает: новый, недогруженный или измененный после загрузки.
-- Последняя строка файла может быть без перевода строки, отсюда разница 0 или -1.
-- Читать с SETTINGS s3_skip_empty_files = 0 и без WHERE по колонкам view: ClickHouse 26.9
-- падает (SIZES_OF_COLUMNS_DOESNT_MATCH), если фильтр по списку файлов S3 проталкивается
-- вниз. Фильтровать уже полученный результат (это делает загрузчик) или через countIf.
-- -----------------------------------------------------------------------------
CREATE VIEW lab08.v_s3_files AS
WITH
loaded AS (
    SELECT source_ref AS l_path, sum(raw_bytes) + count() AS l_bytes
    FROM lab08.stg_transactions WHERE source = 's3' GROUP BY source_ref
    UNION ALL
    SELECT source_ref, sum(raw_bytes) + count() FROM lab08.stg_cancellations  WHERE source = 's3' GROUP BY source_ref
    UNION ALL
    SELECT source_ref, sum(raw_bytes) + count() FROM lab08.stg_exchange_rates WHERE source = 's3' GROUP BY source_ref
    UNION ALL
    SELECT source_ref, sum(raw_bytes) + count() FROM lab08.stg_users       GROUP BY source_ref
    UNION ALL
    SELECT source_ref, sum(raw_bytes) + count() FROM lab08.stg_test_users  GROUP BY source_ref
    UNION ALL
    SELECT source_ref, sum(raw_bytes) + count() FROM lab08.stg_promo_codes GROUP BY source_ref
),
files AS (
    SELECT path AS f_path, toInt64(ifNull(bytes, 0)) AS f_bytes FROM lab08.src_files
)
SELECT
    -- вид файла — по тем же шаблонам путей, что у таблиц src_* (от корня бакета).
    -- Все остальное в бакете (чужие папки, копия сэмпла) — 'other', загрузчик его не трогает
    multiIf(match(f_path, '^[^/]+/batch/day=[^/]+/slot=[^/]+/transactions\\.jsonl$'),       'transactions',
            match(f_path, '^[^/]+/cancellations/day=[^/]+/cancellations\\.jsonl$'),         'cancellations',
            match(f_path, '^[^/]+/exchange_rates/day=[^/]+/rates\\.jsonl$'),                'exchange_rates',
            match(f_path, '^[^/]+/reference/users\\.jsonl$'),                              'users',
            match(f_path, '^[^/]+/reference/test_users\\.jsonl$'),                         'test_users',
            match(f_path, '^[^/]+/reference/promo_codes\\.jsonl$'),                        'promo_codes',
                                                                                             'other') AS kind,
    f_path                                                                  AS path,
    f_bytes                                                                 AS s3_bytes,
    toInt64(l_bytes)                                                        AS loaded_bytes,
    toUInt8((s3_bytes - loaded_bytes) IN (0, -1))                           AS is_synced
FROM files
LEFT JOIN loaded ON loaded.l_path = files.f_path;
