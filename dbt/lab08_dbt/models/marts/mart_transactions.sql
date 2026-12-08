-- Витрина для дашборда (БТ-01…04, 06, 07, 09…11): одна строка = одна транзакция ядра.
-- Все определения метрик — здесь. Superset только суммирует и группирует.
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

closed_days as (
        -- день D закрыт, когда загружен файл отмен за D+1 и проверки за день D прошли без FAIL
        -- (БТ, раздел 4.6)
select  distinct toDate(slot) - 1        as closed_date
from    {{ source('stg', 'stg_cancellations') }}
where   source = 's3'
), failed_days as (
select  distinct day                     as failed_date
from    {{ ref('dq_daily') }}
where   status = 'FAIL'
), promos as (
select  promo_code_id                    as p_promo_code_id
    ,   code                             as p_code
    ,   max_uses                         as p_max_uses
from    {{ ref('core_promo_codes') }}
)

        -- ключ
select  t.tx_key
    ,   t.transaction_id
        -- время, UTC
    ,   t.created_at
    ,   t.tx_date
    ,   toHour(t.created_at)                                                as hour
    ,   concat(toString(toDayOfWeek(t.created_at)), ' ',
               arrayElement(['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'],
                            toDayOfWeek(t.created_at)))                     as weekday
    ,   toUInt8(t.tx_date in (select closed_date from closed_days)
                and t.tx_date not in (select failed_date from failed_days)) as is_day_closed
        -- измерения для фильтров и группировок
    ,   t.user_id
    ,   t.user_group
    ,   t.is_test
    ,   t.status_group
    ,   t.transaction_type
    ,   t.currency
    ,   p.p_code                                                            as promo_code
    ,   t.cancel_reason
        -- меры: Superset их суммирует
    ,   toUInt8(1)                                                          as tx_cnt
    ,   t.is_purchase                                                       as purchase_cnt
    ,   toUInt8(t.is_purchase = 1 and t.is_cancelled = 0)                   as purchase_net_cnt
    ,   t.is_cancelled                                                      as cancelled_cnt
    ,   if(t.status_group = 'success', t.amount, 0)                         as turnover_amount
    ,   if(t.status_group = 'success', t.amount_tgrk, 0)                    as turnover_tgrk
    ,   if(t.is_purchase = 1, t.amount_tgrk, 0)                             as revenue_gross_tgrk
    ,   if(t.is_purchase = 1 and t.is_cancelled = 0, t.amount_tgrk, 0)      as revenue_net_tgrk
    ,   if(t.is_cancelled = 1, t.amount_tgrk, 0)                            as cancelled_tgrk
        -- мера для среднего, а не для суммы
    ,   t.hours_to_cancel
        -- промокоды (БТ-04): использование = покупка с промокодом
    ,   toUInt8(t.is_purchase = 1 and t.promo_code_id is not null
                and t.is_promo_expired = 0)                                 as promo_use_in_time
    ,   toUInt8(t.is_purchase = 1 and t.promo_code_id is not null
                and t.is_promo_expired = 1)                                 as promo_use_expired
    ,   p.p_max_uses                                                        as promo_max_uses
        -- водяной знак: до какой загрузки staging дошла сборка (macros/changed_days.sql)
    ,   {{ staging_loaded_at() }}                                           as src_loaded_at
from    {{ ref('core_transactions') }} as t
        left join promos as p on p.p_promo_code_id = t.promo_code_id
        {% if is_incremental() %}
where   t.tx_date in (select d from changed)
        {% endif %}
