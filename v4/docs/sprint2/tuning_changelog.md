# Tuning Changelog — Gate 1C / Sprint 2

Ghi nhận lịch sử tinh chỉnh hiệu năng, bộ nhớ và cấu hình vận hành thực tế sau Gate 1C trên môi trường Host và cụm Docker hiện hành.

## 1. Cấu hình Host & Hạ tầng lưu trữ / message bus
* **WSL2 `.wslconfig` memory limit:** `6.5 GB` — giữ cụm Docker và Host vận hành ổn định, không thrash swap.
* **PostgreSQL 16 host port:** `5433` (cấu hình `5433:5432` trong `v4/docker-compose.yml`).
* **Kafka log segment:** `32 MB` (`KAFKA_LOG_SEGMENT_BYTES=33554432`, `segment.bytes=33554432`).

## 2. Cấu hình Streaming & State Store
* **Q1 trigger interval (`Q1_TRIGGER_INTERVAL`):** `1.5s` (`"1.5 seconds"` trong `v4/src/streaming/app.py` / `v4/docker-compose.yml`).
* **Q3 `maxBytesPerTrigger` (`Q3_MAX_BYTES_PER_TRIGGER`):** `8m` — giới hạn lưu lượng mỗi micro-batch chuyển từ Delta Bronze sang Silver.
* **State Store:** `RocksDBStateStoreProvider` kèm `rocksdb.compactOnCommit=true`.

## 3. Cấu hình Maintenance & VACUUM (`maint_spark`)
Áp dụng parallelism cap trên `maint_spark` (bản vá Gate 1C `9547256` chống tràn executor `512m` khi chạy `VACUUM`):
* `spark.sql.shuffle.partitions=32`
* `spark.sql.sources.parallelPartitionDiscovery.parallelism=8`
* `spark.databricks.delta.vacuum.parallelDelete.enabled=false`
