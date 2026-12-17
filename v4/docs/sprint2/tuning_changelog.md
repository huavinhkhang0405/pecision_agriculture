# Tuning Changelog — Gate 1C / Sprint 2

Ghi nhận chi tiết cấu hình Host, các tham số tinh chỉnh hiệu năng/bộ nhớ sau Gate 1C và đối chiếu thay đổi so với bản thiết kế gốc V3.6.

## 1. Cấu hình Host WSL2 (`C:\Users\DELL\.wslconfig`)
> Lưu ý: Tệp `C:\Users\DELL\.wslconfig` nằm trên máy Host Windows, không commit vào Git.

- **Memory limit:** `6656MB` (~`6.5 GB` cấp cho WSL2; thực nhận trên môi trường chạy là `6.3 GiB`) — giữ cụm Docker và Host vận hành ổn định, hạn chế thrash swap.
- **Processors:** `4`
- **Swap:** `1GB`
- **Sparse VHD:** `sparseVhd=true`

## 2. Các tham số & cấu hình thực tế sau Gate 1C
1. **WSL2 `.wslconfig` memory limit:** `6656MB` (~`6.5 GB` cấp cho WSL2, thực nhận `6.3 GiB`).
2. **Q1 trigger interval (`Q1_TRIGGER_INTERVAL`):** `1.5s` (`"1.5 seconds"` trong `v4/src/streaming/app.py` / `v4/docker-compose.yml`).
3. **Q3 `maxBytesPerTrigger` (`Q3_MAX_BYTES_PER_TRIGGER`):** `8m` (giới hạn lưu lượng mỗi micro-batch từ Delta Bronze sang Silver; có thể override qua `V4_Q3_MAX_BYTES_PER_TRIGGER`).
4. **State Store:** `RocksDBStateStoreProvider` kèm `rocksdb.compactOnCommit=true`.
5. **PostgreSQL 16 host port:** `5433` (`5433:5432` trong `v4/docker-compose.yml`).
6. **Kafka log segment:** `32 MB` (`KAFKA_LOG_SEGMENT_BYTES=33554432`, `segment.bytes=33554432`).
7. **`VACUUM` parallelism cap trên `maint_spark`:**
   - `spark.sql.shuffle.partitions=32`
   - `spark.sql.sources.parallelPartitionDiscovery.parallelism=8`
   - `spark.databricks.delta.vacuum.parallelDelete.enabled=false`
   *(Bản vá Gate 1C `9547256` chống tràn executor `512m` khi chạy `VACUUM`.)*

## 3. Đối chiếu thay đổi so với bản thiết kế gốc V3.6

| Hạng mục | Trước (V3.6 / Chưa vá) | Sau (V4 / Gate 1C) | Lý do |
| :--- | :--- | :--- | :--- |
| **Lưu trữ Lakehouse** | MinIO S3 | Shared Docker Volume (`/data/lakehouse`, UID 185) | Giảm ~500 MB RAM, ~500 MB đĩa và loại bỏ độ trễ S3A |
| **Tổng RAM & Đĩa cụm** | ~8.7 GB RAM / 22–25 GB đĩa | Lean Edition ~5.1–5.5 GB RAM / `< 5.5 GB` đĩa | 2 Workers × 1 core (thay vì 2 cores) và 4 Kafka partitions (thay vì 6) |
| **Chống Backlog Deadlock ở Q2–Q3** | Q2 không coalesce + Q3 `maxFilesPerTrigger=12` | Q2 `.coalesce(1)` + Q3 `maxBytesPerTrigger=8m` (`V4_Q3_MAX_BYTES_PER_TRIGGER`) | Tránh kẹt backlog và deadlock khi xử lý micro-batch giữa Q2 và Q3 |
| **Chống xung đột port PG Host** | Port `5432` | `5433:5432` | Tránh trùng cổng với dịch vụ PostgreSQL 17 cài sẵn trên Windows |
| **Hotfix Gate 1C** | Image nặng, cờ `-Xmx640m` trùng trên Driver, `VACUUM` song song chưa giới hạn | Cắt gọn `v4-spark:3.5.3` (`2.78 GB -> 2.12 GB`), bỏ cờ `-Xmx640m` trùng trên Driver, `parallelDelete.enabled=false` & `parallelPartitionDiscovery.parallelism=8` trên `maint_spark` | Giảm dung lượng image/bộ nhớ và chống tràn executor `512m` khi chạy `VACUUM` |
