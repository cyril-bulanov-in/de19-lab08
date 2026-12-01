-- Промокоды: последняя версия каждой записи справочника.
-- Срок действия включительно: в день expiry_date промокод еще действует (БТ-04).
{{ config(order_by='promo_code_id') }}

with s as (
    select
        promo_code_id as s_promo_code_id,
        code          as s_code,
        max_uses      as s_max_uses,
        expiry_date   as s_expiry_date,
        loaded_at     as s_loaded_at
    from {{ source('stg', 'stg_promo_codes') }} final
    where json_ok = 1
      and promo_code_id is not null
)

select
    assumeNotNull(s_promo_code_id)         as promo_code_id,
    argMax(s_code, s_loaded_at)            as code,
    argMax(s_max_uses, s_loaded_at)        as max_uses,
    argMax(s_expiry_date, s_loaded_at)     as expiry_date
from s
group by s_promo_code_id
