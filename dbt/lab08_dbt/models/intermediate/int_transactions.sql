-- Транзакции без повторов: одна строка на ключ (transaction_id, created_at).
-- В staging одна и та же транзакция может лежать дважды: из S3 и из Kafka.
-- Если запись есть в S3, берем ее (батч — источник правды), иначе версию из Kafka.
-- Строки, которые не JSON или без ключа, сюда не попадают; их считает слой качества данных.
-- Инкрементальная: пересчитываются только дни из changed_days() (macros/changed_days.sql),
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
    select
        transaction_id   as s_transaction_id,
        created_at       as s_created_at,
        user_id          as s_user_id,
        user_uuid        as s_user_uuid,
        amount           as s_amount,
        currency         as s_currency,
        transaction_type as s_transaction_type,
        promo_code_id    as s_promo_code_id,
        status           as s_status,
        source           as s_source,
        loaded_at        as s_loaded_at
    from {{ source('stg', 'stg_transactions') }} final
    where json_ok = 1
      and transaction_id is not null
      and created_at is not null
    {% if is_incremental() %}
      -- по slot ClickHouse читает только нужные партиции staging; запас в день — на транзакции
      -- у границы суток, лежащие в файле соседнего дня. Точный отбор — по дню транзакции
      and toDate(slot) in (select arrayJoin([d - 1, d, d + 1]) from changed)
      and toDate(assumeNotNull(created_at)) in (select d from changed)
    {% endif %}
)

select
    assumeNotNull(s_transaction_id)                                       as transaction_id,
    assumeNotNull(s_created_at)                                           as created_at,
    argMax(s_user_id,          (s_source = 's3', s_loaded_at))            as user_id,
    argMax(s_user_uuid,        (s_source = 's3', s_loaded_at))            as user_uuid,
    argMax(s_amount,           (s_source = 's3', s_loaded_at))            as amount,
    argMax(s_currency,         (s_source = 's3', s_loaded_at))            as currency,
    argMax(s_transaction_type, (s_source = 's3', s_loaded_at))            as transaction_type,
    argMax(s_promo_code_id,    (s_source = 's3', s_loaded_at))            as promo_code_id,
    argMax(s_status,           (s_source = 's3', s_loaded_at))            as status,
    max(s_source = 's3')                                                  as in_batch,
    max(s_source = 'kafka')                                               as in_stream,
    if(max(s_source = 's3') = 1, 's3', 'kafka')                           as taken_from,
    min(s_loaded_at)                                                      as first_loaded_at,
    -- водяной знак: до какой загрузки staging дошла сборка (macros/changed_days.sql)
    {{ staging_loaded_at() }} as src_loaded_at
from s
group by s_transaction_id, s_created_at
