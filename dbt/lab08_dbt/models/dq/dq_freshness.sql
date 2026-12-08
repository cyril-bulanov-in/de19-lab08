-- Сколько минут назад были проверки и загрузка (БТ-08). Это view: now() считается при открытии
-- дашборда, а не при сборке, поэтому число всегда актуальное.
--   minutes_since_check  — жив ли Airflow (проверки пересобираются каждым прогоном)
--   minutes_since_load   — жив ли батч (когда в staging последний раз пришли новые строки из S3)
--   minutes_since_stream — жив ли стрим (последнее сообщение из Kafka); NULL, если стрим не подключен
-- Пороги: до 15 минут green, до 30 yellow, дальше red (расписание 10 минут плюс длительность прогона).
{{ config(materialized='view') }}

with m as (
select  dateDiff('minute', (select max(checked_at) from {{ ref('dq_daily') }}), now())    as minutes_since_check
    ,   dateDiff('minute', (select  max(loaded_at)
                            from    {{ source('stg', 'stg_transactions') }}
                            where   source = 's3'), now())                                    as minutes_since_load
    ,   dateDiff('minute', (select  if(count() = 0, null, max(loaded_at))
                            from    {{ source('stg', 'stg_transactions') }}
                            where   source = 'kafka'), now())                                 as minutes_since_stream
)

select  minutes_since_check
    ,   multiIf(minutes_since_check <= 15, 'green', minutes_since_check <= 30, 'yellow', 'red')  as check_status
    ,   minutes_since_load
    ,   multiIf(minutes_since_load <= 15, 'green', minutes_since_load <= 30, 'yellow', 'red')    as load_status
    ,   minutes_since_stream
    ,   multiIf(minutes_since_stream is null, 'off',
                minutes_since_stream <= 15, 'green', minutes_since_stream <= 30, 'yellow', 'red') as stream_status
from    m
