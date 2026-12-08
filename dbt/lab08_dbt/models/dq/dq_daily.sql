-- Проверки качества данных по дням (БТ-08): одна строка = день × проверка.
--   kind = share        доля против ожидаемой: OK, если |факт − ожидание| <= max(ожидание / 2, 1 п.п.), иначе WARN.
--                       За сегодняшний, еще не закончившийся день — INFO: доли за часть дня
--                       не сравнимы с дневными (тестовые активны не весь день, повторы id копятся к вечеру)
--   kind = files        файлов слотов за день против ожидаемых: меньше — FAIL (отсутствие файла — ошибка по БТ)
-- files_unsynced: файлы дня, у которых размер в S3 не совпал с загруженным (после загрузки должно быть 0) — FAIL
--   kind = warn_if_any  любое ненулевое число — WARN
--   kind = fail_if_any  любое ненулевое число — FAIL
--   kind = info         только показываем значение, статус INFO, на закрытие дня не влияет
-- FAIL за день не дает закрыть день (is_day_closed в mart_transactions).
-- Сверка батча и стрима (считаем только там, где стрим вообще есть):
--   stream_only — есть в Kafka, нет в S3, хотя прошло больше 30 минут (батч опаздывает на слот + публикацию)
--   batch_only  — есть в S3, нет в Kafka, начиная с часа после первого сообщения стрима
--                 (раньше топик уже очищен по сроку хранения, и это не ошибка)
-- checked_at — время сборки модели: по нему дашборд показывает, сколько минут назад были проверки.
-- s3_skip_empty_files = 0: иначе ClickHouse пропускает пустые файлы, и пустые слоты считаются пропавшими
-- Инкрементальная: пересчитываются только дни из changed_days() (macros/changed_days.sql),
-- каждый такой день заменяется целиком (insert_overwrite: партиция = день).
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='day',
    order_by='(day, check_name)',
    query_settings={'s3_skip_empty_files': 0}
) }}

with
{% if is_incremental() %}
changed as ({{ changed_days() }}),
{% endif %}

stream as (
select  min(created_at) + interval 1 hour                                   as s_start
    ,   count()                                                             as s_n
from    {{ ref('core_transactions') }}
where   in_stream = 1
), tx as (
select  tx_date                                                             as t_day
    ,   avg(dq_user_empty)                                                  as t_user_empty
    ,   avg(dq_user_unknown)                                                as t_user_unknown
    ,   avg(dq_amount_negative)                                             as t_amount_negative
    ,   avg(dq_amount_zero)                                                 as t_amount_zero
    ,   1 - uniqExact(transaction_id) / count()                             as t_id_repeated
    ,   ifNull(sum(dq_promo_expired)
               / nullIf(countIf(is_purchase = 1 and promo_code_id is not null), 0), 0)
                                                                            as t_promo_expired
    ,   avg(is_test)                                                        as t_test_share
    ,   sum(dq_rate_fallback)                                               as t_rate_fallback
    ,   sum(dq_rate_missing)                                                as t_rate_missing
    ,   countIf(in_stream = 1 and in_batch = 0 and created_at < now() - interval 30 minute)
                                                                            as t_stream_only
    ,   countIf(in_batch = 1 and in_stream = 0
                and (select s_n from stream) > 0
                and created_at >= (select s_start from stream))             as t_batch_only
from    {{ ref('core_transactions') }}
        {% if is_incremental() %}
where   tx_date in (select d from changed)
        {% endif %}
group   by tx_date
), files as (
        -- сверка файлов бакета (view v_s3_files). Без WHERE по view: фильтр по списку файлов S3
        -- роняет ClickHouse 26.9, поэтому только countIf. Чужие файлы ('other') не считаются
select  toDate(ifNull(toDateOrNull(extract(path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})')), 0)) as f_day
    ,   countIf(kind = 'transactions')                                      as f_files
    ,   countIf(kind in ('transactions', 'cancellations', 'exchange_rates') and is_synced = 0)
                                                                            as f_unsynced
from    {{ source('stg', 'v_s3_files') }}
group   by f_day
), orphans as (
select  cancel_date                                                         as o_day
    ,   count()                                                             as o_cancels
from    {{ ref('core_cancellations') }}
where   is_orphan = 1
group   by cancel_date
), days as (
select  day
from    (
        select  t_day as day
        from    tx
        union distinct
        select  f_day as day
        from    files
        where   f_files > 0 or f_unsynced > 0
        )
        {% if is_incremental() %}
where   day in (select d from changed)
        {% endif %}
), wide as (
select  days.day                                                            as day
    ,   tx.*
    ,   files.f_files                                                       as f_files
    ,   files.f_unsynced                                                    as f_unsynced
        -- сколько файлов уже должно быть: за прошлые дни 144, за сегодня — по прошедшим слотам
        -- (минус один слот на публикацию)
    ,   least(144, greatest(0, intDiv(dateDiff('minute', toDateTime(days.day, 'UTC'), now('UTC')), 10) - 1))
                                                                            as f_expected
    ,   orphans.o_cancels                                                   as o_cancels
from    days
        left join tx      on tx.t_day      = days.day
        left join files   on files.f_day   = days.day
        left join orphans on orphans.o_day = days.day
), checks as (
select  day
    ,   tupleElement(c, 1)                                                  as check_name
    ,   tupleElement(c, 2)                                                  as kind
    ,   round(tupleElement(c, 3), 4)                                        as actual
    ,   tupleElement(c, 4)                                                  as expected
from    wide
        array join [
                ('user_empty_share',     'share',       toFloat64(t_user_empty),      0.05)
            ,   ('user_unknown_share',   'share',       toFloat64(t_user_unknown),    0.03)
            ,   ('amount_negative_share','share',       toFloat64(t_amount_negative), 0.10)
            ,   ('amount_zero_share',    'share',       toFloat64(t_amount_zero),     0.01)
            ,   ('id_repeated_share',    'share',       toFloat64(t_id_repeated),     0.05)
            ,   ('promo_expired_share',  'info',        toFloat64(t_promo_expired),   0.02)
            ,   ('test_users_share',     'share',       toFloat64(t_test_share),      if(toDayOfWeek(day) >= 6, 0.0, 0.20))
            ,   ('slot_files',           'files',       toFloat64(f_files),           toFloat64(f_expected))
            ,   ('files_unsynced',       'fail_if_any', toFloat64(f_unsynced),        0.0)
            ,   ('orphan_cancellations', 'warn_if_any', toFloat64(o_cancels),         0.0)
            ,   ('rate_fallback',        'warn_if_any', toFloat64(t_rate_fallback),   0.0)
            ,   ('rate_missing',         'fail_if_any', toFloat64(t_rate_missing),    0.0)
            ,   ('stream_only',          'warn_if_any', toFloat64(t_stream_only),     0.0)
            ,   ('batch_only',           'warn_if_any', toFloat64(t_batch_only),      0.0)
        ] as c
)
select  day
    ,   check_name
    ,   kind
    ,   actual
    ,   expected
    ,   multiIf(
            kind = 'share' and day >= toDate(now('UTC')), 'INFO',
            kind = 'share',       if(abs(actual - expected) <= greatest(expected / 2, 0.01), 'OK', 'WARN'),
            kind = 'files',       if(actual >= expected, 'OK', 'FAIL'),
            kind = 'warn_if_any', if(actual = 0, 'OK', 'WARN'),
            kind = 'fail_if_any', if(actual = 0, 'OK', 'FAIL'),
            kind = 'info',        'INFO',
                                  'OK')                                     as status
        -- для условного форматирования в Superset: оно работает только с числами
    ,   multiIf(status in ('OK', 'INFO'), 0, status = 'WARN', 1, 2)         as status_code
    ,   now()                                                               as checked_at
        -- водяной знак: до какой загрузки staging дошла сборка (macros/changed_days.sql)
    ,   {{ staging_loaded_at() }}                                           as src_loaded_at
from    checks
