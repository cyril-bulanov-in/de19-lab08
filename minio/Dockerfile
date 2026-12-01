# MinIO для демо-источника S3.
# С октября 2025 MinIO не публикует готовые образы и бинарники community-версии
# (репозиторий архивирован), поэтому собираем из исходников — так же, как на сервере.
# В образе есть и сервер minio, и клиент mc: его использует сервис minio-init.
FROM golang:1 AS build
ENV CGO_ENABLED=0
RUN go install github.com/minio/minio@latest \
 && go install github.com/minio/mc@latest

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
