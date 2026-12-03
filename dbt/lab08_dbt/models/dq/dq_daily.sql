-- Проверки качества данных по дням (БТ-08): одна строка = день × проверка.
--   kind = share        доля против ожидаемой: OK, если |факт − ожидание| <= max(ожидание / 2, 1 п.п.), иначе WARN
--   kind = files        файлов слотов за день против ожидаемых: меньше — FAIL (отсутствие файла — ошибка по БТ)
--   kind = warn_if_any  любое ненулевое число — WARN
--   kind = fail_if_any  любое ненулевое число — FAIL
--   kind = info         только показываем значение, статус INFO, на закрытие дня не влияет
-- FAIL за день не дает закрыть день (is_day_closed в mart_transactions).
-- checked_at — время сборки модели: по нему дашборд показывает, сколько минут назад были проверки.
-- s3_skip_empty_files = 0: иначе ClickHouse пропускает пустые файлы, и пустые ночные слоты считаются пропавшими
{{ config(order_by='(day, check_name)', query_settings={'s3_skip_empty_files': 0}) }}

with tx as (
    select
        tx_date                                                             as t_day,
        avg(dq_user_empty)                                                  as t_user_empty,
        avg(dq_user_unknown)                                                as t_user_unknown,
        avg(dq_amount_negative)                                             as t_amount_negative,
        avg(dq_amount_zero)                                                 as t_amount_zero,
        1 - uniqExact(transaction_id) / count()                             as t_id_repeated,
        ifNull(sum(dq_promo_expired)
               / nullIf(countIf(is_purchase = 1 and promo_code_id is not null), 0), 0)
                                                                            as t_promo_expired,
        avg(is_test)                                                        as t_test_share,
        sum(dq_rate_fallback)                                               as t_rate_fallback,
        sum(dq_rate_missing)                                                as t_rate_missing
    from {{ ref('core_transactions') }}
    group by tx_date
),

files as (
    -- формат One: одна строка на файл, даже пустой. По staging пустой файл не виден (в нем нет строк)
    select
        toDate(extract(_path, 'day=([0-9]{4}-[0-9]{2}-[0-9]{2})'))          as f_day,
        count()                                                             as f_files
    from s3('{{ env_var("LAB08_S3_URL") }}batch/day=*/slot=*/transactions.jsonl', NOSIGN, 'One')
    group by f_day
),

orphans as (
    select cancel_date as o_day, count() as o_cancels
    from {{ ref('core_cancellations') }}
    where is_orphan = 1
    group by cancel_date
),

days as (
    select t_day as day from tx
    union distinct
    select f_day as day from files
),

wide as (
    select
        days.day                                                            as day,
        tx.*,
        files.f_files                                                       as f_files,
        -- сколько файлов уже должно быть: за прошлые дни 144, за сегодня — по прошедшим слотам
        -- (минус один слот на публикацию)
        least(144, greatest(0, intDiv(dateDiff('minute', toDateTime(days.day, 'UTC'), now('UTC')), 10) - 1))
                                                                            as f_expected,
        orphans.o_cancels                                                   as o_cancels
    from days
    left join tx      on tx.t_day      = days.day
    left join files   on files.f_day   = days.day
    left join orphans on orphans.o_day = days.day
),

checks as (
    select
        day,
        tupleElement(c, 1)                                                  as check_name,
        tupleElement(c, 2)                                                  as kind,
        round(tupleElement(c, 3), 4)                                        as actual,
        tupleElement(c, 4)                                                  as expected
    from wide
    array join [
        ('user_empty_share',     'share',       toFloat64(t_user_empty),      0.05),
        ('user_unknown_share',   'share',       toFloat64(t_user_unknown),    0.03),
        ('amount_negative_share','share',       toFloat64(t_amount_negative), 0.10),
        ('amount_zero_share',    'share',       toFloat64(t_amount_zero),     0.01),
        ('id_repeated_share',    'share',       toFloat64(t_id_repeated),     0.05),
        ('promo_expired_share',  'info',        toFloat64(t_promo_expired),   0.02),
        ('test_users_share',     'share',       toFloat64(t_test_share),      if(toDayOfWeek(day) >= 6, 0.0, 0.20)),
        ('slot_files',           'files',       toFloat64(f_files),           toFloat64(f_expected)),
        ('orphan_cancellations', 'warn_if_any', toFloat64(o_cancels),         0.0),
        ('rate_fallback',        'warn_if_any', toFloat64(t_rate_fallback),   0.0),
        ('rate_missing',         'fail_if_any', toFloat64(t_rate_missing),    0.0)
    ] as c
)

select
    day,
    check_name,
    kind,
    actual,
    expected,
    multiIf(
        kind = 'share',       if(abs(actual - expected) <= greatest(expected / 2, 0.01), 'OK', 'WARN'),
        kind = 'files',       if(actual >= expected, 'OK', 'FAIL'),
        kind = 'warn_if_any', if(actual = 0, 'OK', 'WARN'),
        kind = 'fail_if_any', if(actual = 0, 'OK', 'FAIL'),
        kind = 'info',        'INFO',
                              'OK')                                         as status,
    -- для условного форматирования в Superset: оно работает только с числами
    multiIf(status in ('OK', 'INFO'), 0, status = 'WARN', 1, 2)                        as status_code,
    now()                                                                   as checked_at
from checks
