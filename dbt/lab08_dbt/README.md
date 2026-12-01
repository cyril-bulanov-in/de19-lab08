# lab08_dbt — ядро (серебряный слой)

Черновик, еще не запускался.

## Модели

| Модель | Одна строка = | Ключ | Что делает |
|---|---|---|---|
| `int_transactions` | транзакция | `transaction_id` + `created_at` | Сводит S3 и Kafka в одну строку, при наличии берет S3 |
| `core_transactions` | транзакция | `tx_key` | Группы пользователей и статусов, сумма в TGRK, отмена, флаги качества `dq_*` |
| `core_cancellations` | отмена | `cancellation_id` | Привязка к транзакции по id и сумме, признак «без пары» |
| `core_exchange_rates` | курс валюты в момент обновления | `currency` + `rate_ts` | Длинный формат для ASOF JOIN |
| `core_users` | пользователь | `user_id` | Последняя версия, сверка с `test_users` |
| `core_promo_codes` | промокод | `promo_code_id` | Последняя версия |

Порядок: `int_transactions` → `core_cancellations` → `core_transactions`; справочники и курсы независимы.

Все модели — `table`, пересчитываются целиком при каждом запуске (на наших объемах это секунды).

## Запуск

Профиль `profiles.yml` лежит здесь же и не содержит секретов: адрес, пользователь и пароль берутся из переменных `LAB08_CH_*`.

```bash
cd dbt/lab08_dbt
export LAB08_CH_HOST=localhost LAB08_CH_NATIVE_PORT=19000 LAB08_CH_USER=lab08 LAB08_CH_PASSWORD=...
dbt debug && dbt run && dbt test
```

Направление курса меняется переменной: `dbt run --vars '{rate_divides: false}'`.
