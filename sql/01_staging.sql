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
-- =============================================================================

CREATE DATABASE IF NOT EXISTS lab08;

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
-- Справочники: грузятся один раз, только из S3; слотов и партиций нет.
-- Если справочник обновят, новые строки добавятся рядом со старыми;
-- актуальную версию записи выбирает следующий слой по loaded_at.
-- -----------------------------------------------------------------------------
CREATE TABLE lab08.stg_users
(
    raw          String,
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
