-- Транзакции ядра: одна строка на транзакцию, все правила раздела 4 бизнес-требований
-- применены здесь один раз, витрины только агрегируют.
--   * группа пользователя (4.7): real / test / unknown (нет в справочнике) / empty (пустой id)
--   * группа статуса (4.2): success / failed / other; покупка = purchase + completed
--   * сумма в TGRK (4.4, 4.5): последний известный курс на момент транзакции (ASOF JOIN);
--     до самого первого курса — первый курс с флагом; направление курса — var('rate_divides')
--   * отмена (4.6): по привязке из core_cancellations
--   * флаги качества dq_*: строки не удаляются, а помечаются (БТ-08)
-- Инкрементальная: пересчитываются только дни из changed_days() (macros/changed_days.sql),
-- каждый такой день заменяется целиком (insert_overwrite: партиция = день).
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='tx_date',
    order_by='(tx_date, created_at, transaction_id)'
) }}

with
{% if is_incremental() %}
changed as ({{ changed_days() }}),
{% endif %}

t as (
select  transaction_id
    ,   created_at
    ,   user_id
    ,   user_uuid
    ,   amount
    ,   currency
    ,   transaction_type
    ,   promo_code_id
    ,   status
    ,   in_batch
    ,   in_stream
    ,   taken_from
    ,   first_loaded_at
    ,   ifNull(toString(currency), '')     as cur
from    {{ ref('int_transactions') }}
        {% if is_incremental() %}
where   toDate(created_at) in (select d from changed)
        {% endif %}
), rates as (
select  currency                 as r_currency
    ,   rate_ts                  as r_rate_ts
    ,   rate                     as r_rate
    ,   toUInt8(1)               as r_found
from    {{ ref('core_exchange_rates') }}
), first_rates as (
select  currency                 as fr_currency
    ,   argMin(rate, rate_ts)    as fr_rate
    ,   min(rate_ts)             as fr_rate_ts
    ,   toUInt8(1)               as fr_found
from    {{ ref('core_exchange_rates') }}
group   by currency
), users as (
select  user_id                  as u_user_id
    ,   is_test                  as u_is_test
    ,   toUInt8(1)               as u_found
from    {{ ref('core_users') }}
), promos as (
select  promo_code_id            as p_promo_code_id
    ,   expiry_date              as p_expiry_date
    ,   toUInt8(1)               as p_found
from    {{ ref('core_promo_codes') }}
), cancels as (
        -- обычно на транзакцию приходится не больше одной отмены; если больше — берем первую и ставим флаг
select  original_transaction_id                    as k_transaction_id
    ,   assumeNotNull(tx_created_at)               as k_created_at
    ,   count()                                    as k_n
    ,   argMin(cancellation_id, cancelled_at)      as k_cancellation_id
    ,   argMin(reason, cancelled_at)               as k_reason
    ,   min(cancelled_at)                          as k_cancelled_at
    ,   toUInt8(1)                                 as k_found
from    {{ ref('core_cancellations') }}
where   is_orphan = 0
        {% if is_incremental() %}
        and toDate(assumeNotNull(tx_created_at)) in (select d from changed)
        {% endif %}
group   by original_transaction_id, tx_created_at
), repeated_ids as (
        -- повтор id ищем по всей истории, а не только в пересчитываемых днях.
        -- Ограничение инкремента: если повтор старого id придет сегодня, флаг получит только
        -- сегодняшняя транзакция, старая — после полного пересчета
select  transaction_id           as d_transaction_id
    ,   toUInt8(1)               as d_found
from    {{ ref('int_transactions') }}
        {% if is_incremental() %}
where   transaction_id in (select transaction_id from t)
        {% endif %}
group   by transaction_id
having  count() > 1
), joined as (
select  t.*
    ,   r.r_rate
    ,   r.r_rate_ts
    ,   ifNull(r.r_found, 0)     as rate_found
    ,   fr.fr_rate
    ,   fr.fr_rate_ts
    ,   ifNull(fr.fr_found, 0)   as first_rate_found
    ,   u.u_is_test
    ,   ifNull(u.u_found, 0)     as user_found
    ,   p.p_expiry_date
    ,   ifNull(p.p_found, 0)     as promo_found
    ,   k.k_n
    ,   k.k_cancellation_id
    ,   k.k_reason
    ,   k.k_cancelled_at
    ,   ifNull(k.k_found, 0)     as cancel_found
    ,   ifNull(d.d_found, 0)     as id_repeated
from    t
        asof left join rates as r
            on  r.r_currency = t.cur
            and t.created_at >= r.r_rate_ts
        left join first_rates  as fr on fr.fr_currency      = t.cur
        left join users        as u  on u.u_user_id         = t.user_id
        left join promos       as p  on p.p_promo_code_id   = t.promo_code_id
        left join cancels      as k  on k.k_transaction_id  = t.transaction_id
                                    and k.k_created_at      = t.created_at
        left join repeated_ids as d  on d.d_transaction_id  = t.transaction_id
), computed as (
select  *
    ,   multiIf(cur = 'TGRK',          toFloat64(1),
                rate_found = 1,        r_rate,
                first_rate_found = 1,  fr_rate,
                null)                                                         as rate_used
    ,   multiIf(cur = 'TGRK',          null,
                rate_found = 1,        r_rate_ts,
                first_rate_found = 1,  fr_rate_ts,
                null)                                                         as rate_ts_used
    ,   toUInt8(cur != 'TGRK' and rate_found = 0 and first_rate_found = 1)   as is_rate_fallback
    ,   toUInt8(cur != 'TGRK' and rate_found = 0 and first_rate_found = 0)   as is_rate_missing
    ,   multiIf(user_id is null,  'empty',
                user_found = 0,   'unknown',
                u_is_test = 1,    'test',
                                  'real')                                     as user_group_
from    joined
)

        -- ключ и время
select  cityHash64(transaction_id, created_at)                            as tx_key
    ,   transaction_id
    ,   created_at
    ,   toDate(created_at)                                                as tx_date
        -- пользователь
    ,   user_id
    ,   user_uuid
    ,   user_group_                                                       as user_group
    ,   toUInt8(user_group_ = 'test')                                     as is_test
        -- тип и статус
    ,   transaction_type
    ,   status
    ,   multiIf(status = 'completed', 'success',
                status = 'failed',    'failed',
                                      'other')                            as status_group
    ,   toUInt8(transaction_type = 'purchase' and status = 'completed')   as is_purchase
        -- деньги
    ,   currency
    ,   amount
    ,   rate_used                                                         as rate
    ,   rate_ts_used                                                      as rate_ts
        {% if var('rate_divides', true) %}
    ,   toDecimal64(toFloat64(amount) / rate_used, 4)                     as amount_tgrk
        {% else %}
    ,   toDecimal64(toFloat64(amount) * rate_used, 4)                     as amount_tgrk
        {% endif %}
    ,   is_rate_fallback
        -- промокод
    ,   promo_code_id
    ,   toUInt8(promo_code_id is not null and promo_found = 0)            as is_promo_unknown
    ,   toUInt8(promo_found = 1 and toDate(created_at) > p_expiry_date)   as is_promo_expired
        -- отмена
    ,   toUInt8(cancel_found)                                             as is_cancelled
    ,   if(cancel_found = 1, k_cancellation_id, null)                     as cancellation_id
    ,   if(cancel_found = 1, k_reason, null)                              as cancel_reason
    ,   if(cancel_found = 1, k_cancelled_at, null)                        as cancelled_at
    ,   if(cancel_found = 1,
           round(dateDiff('second', created_at, k_cancelled_at) / 3600, 2),
           null)                                                          as hours_to_cancel
        -- флаги качества (БТ-08)
    ,   toUInt8(user_group_ = 'empty')                                    as dq_user_empty
    ,   toUInt8(user_group_ = 'unknown')                                  as dq_user_unknown
    ,   toUInt8(amount < 0)                                               as dq_amount_negative
    ,   toUInt8(amount = 0)                                               as dq_amount_zero
    ,   toUInt8(id_repeated)                                              as dq_id_repeated
    ,   toUInt8(promo_found = 1 and toDate(created_at) > p_expiry_date)   as dq_promo_expired
    ,   is_rate_fallback                                                  as dq_rate_fallback
    ,   is_rate_missing                                                   as dq_rate_missing
    ,   toUInt8(cancel_found = 1 and k_n > 1)                             as dq_multi_cancel
        -- происхождение
    ,   in_batch
    ,   in_stream
    ,   taken_from
    ,   first_loaded_at
        -- водяной знак: до какой загрузки staging дошла сборка (macros/changed_days.sql)
    ,   {{ staging_loaded_at() }}                                         as src_loaded_at
from    computed