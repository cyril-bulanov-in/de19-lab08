-- Какие дни пересчитать в инкрементальных моделях (int_transactions, core_transactions,
-- mart_transactions, dq_daily). Возвращает запрос с одной колонкой d (Date, UTC).
--
-- Модель помнит, когда собиралась в последний раз: колонка built_at (у dq_daily — checked_at).
-- Пересчитываем дни, которых коснулись строки staging, загруженные после этого, с запасом в 10 минут:
-- вставка, начатая до сборки и закончившаяся после, тоже попадет в следующий прогон.
-- Загрузка из S3 и dbt идут в даге друг за другом, поэтому пересечься со сборкой могут только
-- вставки из Kafka, а они длятся секунды. 10 минут — запас с большим избытком.
--   * транзакции: день транзакции и день файла слота;
--   * отмены: день файла и предыдущий (отмены за D относятся к транзакциям D или D-1);
--   * курсы: день файла курсов.
-- Сегодня и вчера пересчитываются всегда: там проверки зависят от текущего времени
-- (сколько файлов слотов уже должно быть), даже если новых данных нет.
-- Полный пересчет всех дней — вручную: dbt run --full-refresh.
{% macro changed_days(built_at='built_at') %}
    {%- set since -%}
        (select max({{ built_at }}) - interval 10 minute from {{ this }})
    {%- endset -%}
    select toDate(now('UTC')) as d
    union distinct
    select toDate(now('UTC')) - 1
    union distinct
    select toDate(assumeNotNull(created_at)) from {{ source('stg', 'stg_transactions') }}
    where loaded_at > {{ since }} and created_at is not null
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_transactions') }} where loaded_at > {{ since }}
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_cancellations') }} where loaded_at > {{ since }}
    union distinct
    select toDate(slot) - 1 from {{ source('stg', 'stg_cancellations') }} where loaded_at > {{ since }}
    union distinct
    select toDate(slot) from {{ source('stg', 'stg_exchange_rates') }} where loaded_at > {{ since }}
{% endmacro %}
