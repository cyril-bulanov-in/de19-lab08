-- Пользователи: последняя версия каждой записи справочника.
-- Признак тестового — из users.is_test_user; test_users используется для сверки.
{{ config(order_by='user_id') }}

with s as (
    select
        user_id      as s_user_id,
        user_uuid    as s_user_uuid,
        is_test_user as s_is_test_user,
        loaded_at    as s_loaded_at
    from {{ source('stg', 'stg_users') }} final
    where json_ok = 1
      and user_id is not null
),

latest as (
    select
        assumeNotNull(s_user_id)                  as user_id,
        argMax(s_user_uuid, s_loaded_at)          as user_uuid,
        argMax(s_is_test_user, s_loaded_at)       as is_test_user
    from s
    group by s_user_id
),

test_list as (
    select distinct test_user_uuid
    from {{ source('stg', 'stg_test_users') }} final
    where json_ok = 1
      and test_user_uuid is not null
),

flagged as (
    select
        l.user_id                                                      as f_user_id,
        l.user_uuid                                                    as f_user_uuid,
        toUInt8(ifNull(l.is_test_user, 0))                             as f_is_test,
        toUInt8(l.user_uuid in (select test_user_uuid from test_list)) as f_in_test_list
    from latest as l
)

select
    f_user_id                           as user_id,
    f_user_uuid                         as user_uuid,
    f_is_test                           as is_test,
    f_in_test_list                      as in_test_list,
    -- расхождение справочников: is_test_user не совпадает с наличием в test_users
    toUInt8(f_is_test != f_in_test_list) as dq_test_mismatch
from flagged
