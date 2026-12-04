-- Инкрементальные модели (int_transactions, core_transactions, mart_transactions, dq_daily)
-- пересчитывают только измененные дни. Здесь два макроса.
--
-- staging_loaded_at() — водяной знак: время загрузки самой свежей строки staging на момент сборки.
-- Модель пишет его в колонку src_loaded_at, то есть помнит, до какой загрузки staging она дошла.
--
-- changed_days() — какие дни пересчитать. Возвращает запрос с одной колонкой d (Date, UTC):
--   * дни, которых коснулись строки staging с loaded_at не раньше водяного знака:
--       - транзакции: день транзакции и день файла слота;
--       - отмены: день файла и предыдущий (отмены за D относятся к транзакциям D или D-1);
--       - курсы: день файла курсов;
--   * всегда сегодня и вчера: там проверки зависят от текущего времени
--     (сколько файлов слотов уже должно быть), даже если новых данных нет.
-- Почему это не зависит от скорости загрузки:
--   * загрузка из S3 и dbt идут в даге строго друг за другом: dbt стартует, когда вся загрузка
--     уже видна, сколько бы она ни длилась, а следующая загрузка получит loaded_at позже знака;
--   * Kafka пишет параллельно с dbt, но одним последовательным потоком (один потребитель):
--     вставка, которую сборка еще не видит, всегда получает loaded_at позже всего, что уже
--     видно, и попадет в следующий прогон. Это верно и для истории за прошлые дни,
--     которую стрим читает при первом подключении.
-- Сравнение «не раньше» (>=), а не «позже»: строки последней вставки берем еще раз.
-- У всех строк одной вставки одинаковый loaded_at, так что вставка не потеряется, даже если
-- сборка увидела ее частично. Цена — повторный пересчет дня последнего файла.
-- Полный пересчет всех дней — вручную: dbt run --full-refresh.

{% macro staging_loaded_at() %}
    (select max(m) from (
        select max(loaded_at) as m from {{ source('stg', 'stg_transactions') }}
        union all
        select max(loaded_at) from {{ source('stg', 'stg_cancellations') }}
        union all
        select max(loaded_at) from {{ source('stg', 'stg_exchange_rates') }}
    ))
{% endmacro %}

{% macro changed_days() %}
    {%- set since -%}
        (select max(src_loaded_at) from {{ this }})
    {%- endset -%}
    select toDate(now('UTC')) as d
    union distinct
    select toDate(now('UTC')) - 1
    union distinct
    select toDate(assumeNotNull(created_at)) from {{ source('stg', 'stg_transactions') }}
    where loaded_at >= {{ since }} and created_at is not null
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_transactions') }} where loaded_at >= {{ since }}
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_cancellations') }} where loaded_at >= {{ since }}
    union distinct
    select toDate(slot) - 1 from {{ source('stg', 'stg_cancellations') }} where loaded_at >= {{ since }}
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_exchange_rates') }} where loaded_at >= {{ since }}
{% endmacro %}
