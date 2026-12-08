-- Транзакции без повторов: одна строка на транзакцию (ключ: transaction_id + created_at).
--
-- Одна транзакция может лежать в staging несколько раз: из S3 (батч) и из Kafka (поток).
-- Какую версию брать, решает приоритет источника (s_pick ниже):
--   S3 = 2 (батч — источник правды), Kafka = 1, неизвестный источник = 0.
--   При равном приоритете берется версия, загруженная в staging позже.
--   Новый источник надо явно вписать в приоритет, иначе он проиграет всем.
--
-- Строки, которые не JSON или без ключа, сюда не попадают; их считает слой качества данных.
-- Инкрементальная модель: пересчитываются только дни из changed_days() (macros/changed_days.sql),
-- каждый такой день заменяется целиком (insert_overwrite: партиция = день).
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='toDate(created_at)',
    order_by='(created_at, transaction_id)'
) }}

with
{% if is_incremental() %}
changed as ({{ changed_days() }}),
{% endif %}

s as (
select  transaction_id   as s_transaction_id
    ,   created_at       as s_created_at
    ,   user_id          as s_user_id
    ,   user_uuid        as s_user_uuid
    ,   amount           as s_amount
    ,   currency         as s_currency
    ,   transaction_type as s_transaction_type
    ,   promo_code_id    as s_promo_code_id
    ,   status           as s_status
    ,   source           as s_source
    ,   loaded_at        as s_loaded_at
    ,   -- какую версию транзакции брать: сначала по приоритету источника, потом самую свежую
    ,   (multiIf(source = 's3', 2, source = 'kafka', 1, 0), loaded_at) as s_pick
from    {{ source('stg', 'stg_transactions') }} final
where   json_ok = 1
        and transaction_id is not null
        and created_at is not null
        {% if is_incremental() %}
        -- 1) быстро: читаем только файлы нужных дней и соседних (slot = день файла).
        --    Соседние — на случай, если транзакция у границы суток попала в файл соседнего дня
        and toDate(slot) in (select arrayJoin([d - 1, d, d + 1]) from changed)
        -- 2) точно: оставляем только транзакции нужных дней (created_at = день транзакции)
        and toDate(assumeNotNull(created_at)) in (select d from changed)
        {% endif %}
)

select  assumeNotNull(s_transaction_id)              as transaction_id
    ,   assumeNotNull(s_created_at)                  as created_at
    ,   -- поля берем из выбранной версии транзакции (наибольший s_pick)
    ,   argMax(s_user_id,          s_pick)           as user_id
    ,   argMax(s_user_uuid,        s_pick)           as user_uuid
    ,   argMax(s_amount,           s_pick)           as amount
    ,   argMax(s_currency,         s_pick)           as currency
    ,   argMax(s_transaction_type, s_pick)           as transaction_type
    ,   argMax(s_promo_code_id,    s_pick)           as promo_code_id
    ,   argMax(s_status,           s_pick)           as status
    ,   -- в каких источниках транзакция была (для сверки батча с потоком)
    ,   max(s_source = 's3')                         as in_batch
    ,   max(s_source = 'kafka')                      as in_stream
    ,   -- источник выбранной версии. CAST — чтобы тип колонки остался String, как в таблице
    ,   CAST(argMax(s_source, s_pick) AS String)     as taken_from
    ,   min(s_loaded_at)                             as first_loaded_at
    ,   -- водяной знак: время последней загрузки в staging на момент этой сборки (macros/changed_days.sql)
    ,   {{ staging_loaded_at() }}                    as src_loaded_at
from s
group by s_transaction_id, s_created_at