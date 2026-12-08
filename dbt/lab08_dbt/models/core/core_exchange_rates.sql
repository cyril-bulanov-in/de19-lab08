-- Курсы в длинном формате: одна строка = курс одной валюты в момент обновления.
-- Так «последний известный курс» берется одним ASOF JOIN по валюте и времени.
-- TGRK — базовая валюта, ее курс всегда 1, строк для нее нет.
-- S3 и Kafka сведены по timestamp обновления; при наличии берем версию из S3.
{{ config(order_by='(currency, rate_ts)') }}

with s as (
select  rate_ts        as s_rate_ts
    ,   rate_tgrk_punk as s_punk
    ,   rate_tgrk_rub  as s_rub
    ,   source         as s_source
    ,   loaded_at      as s_loaded_at
from    {{ source('stg', 'stg_exchange_rates') }} final
where   json_ok = 1
        and rate_ts is not null
), updates as (
select  assumeNotNull(s_rate_ts)                              as rate_ts
    ,   argMax(s_punk, (s_source = 's3', s_loaded_at))        as punk
    ,   argMax(s_rub,  (s_source = 's3', s_loaded_at))        as rub
    ,   max(s_source = 's3')                                  as in_batch
    ,   max(s_source = 'kafka')                               as in_stream
from    s
group   by s_rate_ts
)
select  'PUNK' as currency
    ,   rate_ts
    ,   assumeNotNull(punk) as rate
    ,   in_batch
    ,   in_stream
from    updates
where   punk is not null
union all
select  'RUB' as currency
    ,   rate_ts
    ,   assumeNotNull(rub) as rate
    ,   in_batch
    ,   in_stream
from    updates
where   rub is not null
