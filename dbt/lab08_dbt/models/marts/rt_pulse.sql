-- П-02, «пульс» по потоку Kafka: сколько транзакций и какой оборот за последние 15 и 60 минут,
-- сравнение с тем же интервалом сутками раньше и отставание потока.
-- Представление (view): считается в момент запроса, поэтому показывает поток сразу,
-- не дожидаясь прогона DAG'а. Одна строка = окно (15 или 60 минут).
--   * источник — только Kafka: батч приходит файлами раз в 10 минут, последние минуты в нем неполные;
--   * окна отсчитываются от последнего события потока, а не от текущего времени: события приходят
--     с задержкой в несколько секунд, и окно от now() всегда было бы чуть неполным против вчерашнего;
--   * тестовые пользователи не учитываются, как и на основном дашборде по умолчанию (БТ-09);
--   * оборот — успешные транзакции в TGRK по последнему известному курсу (как в ядре, ADR-10);
--   * отставание потока — сколько секунд прошло с последнего события;
--   * без потока (демо-режим) представление пустое.
{{ config(materialized='view') }}

{%- set t_end -%}
    (select max(created_at) from {{ source('stg', 'stg_transactions') }}
     where source = 'kafka' and slot >= now() - interval 1 day)
{%- endset %}

with
s as (
select  assumeNotNull(created_at)          as created_at
    ,   toFloat64(amount)                  as amount
    ,   ifNull(toString(currency), '')     as cur
    ,   status
from    {{ source('stg', 'stg_transactions') }} final
where   source = 'kafka'
        and json_ok = 1
        and transaction_id is not null
        and created_at is not null
        and amount is not null
        -- пустой id и пользователи не из справочника остаются, как в группах ADR-12
        and (user_id is null
             or user_id not in (select user_id from {{ ref('core_users') }} where is_test = 1))
        -- по slot ClickHouse читает только нужные куски: последний час с запасом и то же время сутками раньше
        and (slot >= {{ t_end }} - interval 70 minute
             or slot between {{ t_end }} - interval 1 day - interval 70 minute and {{ t_end }} - interval 1 day)
), rates as (
select  currency                           as r_currency
    ,   rate_ts                            as r_rate_ts
    ,   rate                               as r_rate
from    {{ ref('core_exchange_rates') }}
), priced as (
select  s.created_at                       as created_at
    ,   s.status                           as status
    ,   multiIf(s.cur = 'TGRK', s.amount,
                r.r_rate > 0,
                {% if var('rate_divides', true) %}s.amount / r.r_rate{% else %}s.amount * r.r_rate{% endif %},
                null)                      as amount_tgrk
from    s
        asof left join rates as r
            on  r.r_currency = s.cur
            and s.created_at >= r.r_rate_ts
), windows as (
select  arrayJoin([15, 60])                as window_minutes
), marked as (
select  window_minutes
    ,   status
    ,   amount_tgrk
    ,   created_at > {{ t_end }} - toIntervalMinute(window_minutes)                       as in_now
    ,   created_at > {{ t_end }} - interval 1 day - toIntervalMinute(window_minutes)
            and created_at <= {{ t_end }} - interval 1 day                                as in_yesterday
from    windows
        cross join priced
)

select  window_minutes
    ,   concat('last ', toString(window_minutes), ' min')                                    as window_name
    ,   countIf(in_now)                                                                       as tx
    ,   countIf(in_yesterday)                                                                 as tx_yesterday
    ,   if(tx_yesterday > 0, tx / tx_yesterday - 1, null)                                     as tx_change
    ,   round(sumIf(amount_tgrk, in_now and status = 'completed'), 2)                         as turnover_tgrk
    ,   round(sumIf(amount_tgrk, in_yesterday and status = 'completed'), 2)                   as turnover_tgrk_yesterday
    ,   if(turnover_tgrk_yesterday != 0, turnover_tgrk / turnover_tgrk_yesterday - 1, null)   as turnover_change
    ,   {{ t_end }}                                                                           as last_event_at
    ,   dateDiff('second', {{ t_end }}, now())                                                as lag_seconds
from    marked
group   by window_minutes
order   by window_minutes
