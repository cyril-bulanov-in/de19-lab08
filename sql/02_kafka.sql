-- =============================================================================
-- Lab 8. Стрим из Kafka: ClickHouse сам непрерывно читает топик и раскладывает
-- сообщения в те же таблицы staging, что и батч, с source = 'kafka'.
-- =============================================================================
--   * src_kafka_events — таблица на движке Kafka: каждое сообщение = сырая строка
--     (формат LineAsString не падает на мусоре, как и в S3).
--   * три материализованных представления по полю _source кладут строки
--     в stg_transactions, stg_cancellations, stg_exchange_rates.
--   * новая группа потребителей начинает с самого раннего сообщения, которое
--     еще хранит топик. Пересоздание таблиц продолжает с сохраненного смещения.
--   * шаблон: LAB08_KAFKA_BROKERS, LAB08_KAFKA_TOPIC, LAB08_KAFKA_GROUP подставляет sed.
--   * представления пишут в таблицы staging: после их пересоздания (01_staging.sql)
--     этот файл надо применить заново.
-- =============================================================================

DROP VIEW IF EXISTS lab08.mv_kafka_transactions;
DROP VIEW IF EXISTS lab08.mv_kafka_cancellations;
DROP VIEW IF EXISTS lab08.mv_kafka_exchange_rates;
DROP TABLE IF EXISTS lab08.src_kafka_events;

CREATE TABLE lab08.src_kafka_events (line String)
ENGINE = Kafka
SETTINGS
    kafka_broker_list   = '${LAB08_KAFKA_BROKERS}',
    kafka_topic_list    = '${LAB08_KAFKA_TOPIC}',
    kafka_group_name    = '${LAB08_KAFKA_GROUP}',
    kafka_format        = 'LineAsString',
    kafka_num_consumers = 1;

-- транзакции: слот — десятиминутка по времени события
CREATE MATERIALIZED VIEW lab08.mv_kafka_transactions TO lab08.stg_transactions AS
SELECT
    line                                                                        AS raw,
    'kafka'                                                                     AS source,
    toStartOfInterval(toDateTime(toInt64OrZero(JSONExtractRaw(line, 'created_at')), 'UTC'),
                      INTERVAL 10 MINUTE)                                       AS slot,
    concat(_topic, '/', toString(_partition), '/', toString(_offset))           AS source_ref
FROM lab08.src_kafka_events
WHERE JSONExtractString(line, '_source') = 'transaction';

-- отмены: слот — день отмены
CREATE MATERIALIZED VIEW lab08.mv_kafka_cancellations TO lab08.stg_cancellations AS
SELECT
    line                                                                        AS raw,
    'kafka'                                                                     AS source,
    toStartOfDay(ifNull(parseDateTimeOrNull(JSONExtractString(line, 'cancelled_at'),
                                            '%Y %b %d %H:%i', 'UTC'),
                        toDateTime(0, 'UTC')))                                  AS slot,
    concat(_topic, '/', toString(_partition), '/', toString(_offset))           AS source_ref
FROM lab08.src_kafka_events
WHERE JSONExtractString(line, '_source') = 'cancellation';

-- курсы: слот — день обновления
CREATE MATERIALIZED VIEW lab08.mv_kafka_exchange_rates TO lab08.stg_exchange_rates AS
SELECT
    line                                                                        AS raw,
    'kafka'                                                                     AS source,
    toStartOfDay(toDateTime(toInt64OrZero(JSONExtractRaw(line, 'timestamp')), 'UTC')) AS slot,
    concat(_topic, '/', toString(_partition), '/', toString(_offset))           AS source_ref
FROM lab08.src_kafka_events
WHERE JSONExtractString(line, '_source') = 'exchange_rate';
