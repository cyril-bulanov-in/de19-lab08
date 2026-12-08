-- Отмены: одна строка на cancellation_id (S3 и Kafka сведены, при наличии берем S3).
-- Привязка к транзакции (БТ, раздел 4.6): тот же id и та же сумма
-- (original_transaction_id = transaction_id и refund_amount = amount).
-- Если подходящих транзакций несколько, берем последнюю из совершенных до отмены
-- и ставим флаг dq_ambiguous_match. Если ни одной — отмена «без пары» (is_orphan).
-- Пересобирается целиком при каждом прогоне: отмен в десятки раз меньше, чем транзакций.
{{ config(order_by='cancellation_id') }}
with s as (
select  cancellation_id         as s_cancellation_id
    ,   original_transaction_id as s_original_transaction_id
    ,   reason                  as s_reason
    ,   cancelled_at            as s_cancelled_at
    ,   refund_amount           as s_refund_amount
    ,   source                  as s_source
    ,   loaded_at               as s_loaded_at
        -- какую версию отмены брать: сначала по приоритету источника, потом самую свежую
        -- (S3 = 2 — источник правды, Kafka = 1, неизвестный источник = 0)
    ,   (multiIf(source = 's3', 2, source = 'kafka', 1, 0), loaded_at) as s_pick
from    {{ source('stg', 'stg_cancellations') }} final
where   json_ok = 1
        and cancellation_id is not null
), c as (
select  assumeNotNull(s_cancellation_id)                                      as c_cancellation_id
    ,   argMax(s_original_transaction_id, s_pick)                             as c_original_transaction_id
    ,   argMax(s_reason,                  s_pick)                             as c_reason
    ,   argMax(s_cancelled_at,            s_pick)                             as c_cancelled_at
    ,   argMax(s_refund_amount,           s_pick)                             as c_refund_amount
    ,   max(s_source = 's3')                                                  as c_in_batch
    ,   max(s_source = 'kafka')                                               as c_in_stream
from s
group by s_cancellation_id
), candidates as (
select  c.c_cancellation_id as m_cancellation_id
    ,   t.created_at        as m_created_at
        -- cancelled_at записан с точностью до минуты, поэтому сравниваем с запасом в минуту
    ,   toUInt8(t.created_at <= c.c_cancelled_at + interval 1 minute) as m_before_cancel
from    c
        inner join (
        -- только транзакции с id из отмен: правая часть JOIN держится в памяти,
        -- поэтому не тащим туда всю таблицу транзакций
        select  transaction_id
            ,   amount
            ,   created_at
        from    {{ ref('int_transactions') }}
        where   transaction_id in (select c_original_transaction_id from c)
        ) as t on  t.transaction_id = c.c_original_transaction_id and t.amount = c.c_refund_amount
), matched as (
select  m_cancellation_id
    ,   count()                                                as m_candidates
    ,   argMax(m_created_at, (m_before_cancel, m_created_at))  as m_tx_created_at
from    candidates
group   by m_cancellation_id
)
select  c.c_cancellation_id                                    as cancellation_id
    ,   c.c_original_transaction_id                            as original_transaction_id
    ,   c.c_reason                                             as reason
    ,   c.c_cancelled_at                                       as cancelled_at
    ,   toDate(c.c_cancelled_at)                               as cancel_date
    ,   c.c_refund_amount                                      as refund_amount
        -- created_at найденной транзакции: вместе с original_transaction_id это ключ транзакции
    ,   if(ifNull(m.m_candidates, 0) = 0, null, m.m_tx_created_at) as tx_created_at
    ,   toUInt32(ifNull(m.m_candidates, 0))                    as n_candidates
    ,   toUInt8(ifNull(m.m_candidates, 0) = 0)                 as is_orphan
    ,   toUInt8(ifNull(m.m_candidates, 0) > 1)                 as dq_ambiguous_match
    ,   c.c_in_batch                                           as in_batch
    ,   c.c_in_stream                                          as in_stream
from    c
        left join matched as m on m.m_cancellation_id = c.c_cancellation_id