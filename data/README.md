# data/sample

Сэмпл курса за 16–22 ноября 2026 (+ запоздавшие отмены за 23 ноября):

- `transactions_sample.jsonl`, `cancellations_sample.jsonl`, `exchange_rates_sample.jsonl` — образ батча S3
- `events_sample.jsonl` — образ потока Kafka (те же записи с полем `_source`)
- `users.jsonl`, `test_users.jsonl`, `promo_codes.jsonl` — справочники

Используется в демо-режиме: сервис `demo-data` раскладывает его по структуре бакета, `minio-init` заливает в MinIO.
