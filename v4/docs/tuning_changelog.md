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

---

## 4. Đợt tinh chỉnh Gate 2C — Khắc phục trễ đuôi PoC P4 (PR #24 & PR #25)

- **Ngày ghi nhận:** `2026-12-18`
- **Nhánh & Commit:** `feat/v4-lean-lakehouse` — PR #24 (`8293e96`) và PR #25 (`5500bad`)
- **Mục tiêu:** Giải quyết triệt để lỗi `BUG-S2-01` khiến độ trễ `p95` ổn định `50 msg/s` trong PoC P4 Part A vượt ngưỡng `< 5,000 ms` mà vẫn giữ RAM Worker `< 85%` và `OOMKilled=false` trên cụm Host `WSL2 6.3 GiB RAM`.

### 4.1. Chi tiết 4 nhóm thay đổi cấu hình & mã nguồn

1. **`SPARK_WORKER_CORES` & Độ song song xử lý (`v4/docker-compose.yml`):**
   - Nâng `SPARK_WORKER_CORES` từ `1 -> 2` trên cả `spark-worker-1` và `spark-worker-2` (`--cores 2`, `--executor-cores 2`, `--total-executor-cores 4`).
   - Khớp tỷ lệ `1:1` với `4` partition của topic Kafka `sensor_data`, loại bỏ hoàn toàn hàng đợi thực thi 2 đợt trong mỗi micro-batch Q1.

2. **RocksDB & Tinh chỉnh Streaming (`v4/docker-compose.yml`, `v4/src/streaming/app.py`, `v4/src/streaming/q1_fast_path.py`):**
   - Bật `spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true` để ghi tăng dần thay vì chụp full snapshot mỗi micro-batch `1.5s`.
   - Đặt `spark.sql.streaming.stateStore.rocksdb.compactOnCommit=false` (cập nhật so với mức `true` ở Gate 1C) và `spark.sql.streaming.stateStore.rocksdb.trackTotalNumberOfRows=false`.
   - Đặt `spark.sql.streaming.minBatchesToRetain=10`, `spark.sql.streaming.fileSink.log.compactInterval=20`, và `spark.sql.streaming.stateStore.maintenanceInterval=120s`.
   - Đặt `.option("kafka.fetch.max.wait.ms", "50")` trong nguồn đọc Kafka của Q1 (`start_q1_fast_path`) thay vì mặc định `500 ms`.

3. **Fair Scheduler, Cô lập Q1/Q2/Q3, Tái sử dụng kết nối PostgreSQL & Harness (`v4/configs/fairscheduler.xml`, `v4/src/streaming/q1_fast_path.py`, `v4/src/streaming/q2_bronze_dlq.py`, `v4/src/streaming/q3_silver.py`, `v4/src/streaming/app.py`, `v4/tests/poc/_poc_helpers.py`, `v4/tests/poc/test_p4_latency_late_72h.py`):**
   - Nâng `minShare` của pool `fast` trong `v4/configs/fairscheduler.xml` từ `1 -> 2` (`schedulingMode=FAIR`, `weight=100`).
   - Đặt `Q3_TRIGGER_INTERVAL=60 seconds` trong `v4/docker-compose.yml` và `AppConfig` (`v4/src/streaming/app.py`) để tách pha khỏi Q2 (`30 seconds`), tránh tranh chấp chu kỳ với Q1.
   - Gắn tường minh `spark.scheduler.pool` ngay bên trong hàm `foreachBatch`: pool `fast` trong `_write_batch_to_postgres` (Q1) và pool `ingest_silver` trong `_route_bronze_and_dlq` (Q2) và `_write_silver_batch` (Q3).
   - Gỡ bỏ kiểm tra thừa `batch_df.rdd.isEmpty()` gây lặp DAG trước `collect()` trong Q1 (`_write_batch_to_postgres`) và Q2 (`_route_bronze_and_dlq`); ở Q3 (`_write_silver_batch`), dùng `persisted = batch_df.persist()` kèm `try/finally: persisted.unpersist()` để không tính lại DAG khi kiểm tra rỗng.
   - Bật tái sử dụng kết nối `psycopg2` trong Q1 (`reuse_conn=True` với `_get_pg_connection(pg_dsn)` tự động kết nối lại tối đa 2 lần khi kết nối đóng/cũ).
   - Bổ sung `PersistentKafkaProducer` và rào chờ khởi tạo đồng bộ đủ 3 query (`wait_for_streaming_queries_ready` cho `q1_fast`, `q2_bronze`, `q3_silver`) trong bộ kiểm thử PoC P4.

### 4.2. Hiệu quả thực đo (Before → After)

| Giai đoạn đo (`50 msg/s`, `1,250` mẫu sau warmup) | `p50 (ms)` | `p95 (ms)` | `p99 (ms)` | Trạng thái ngưỡng `< 5,000 ms` |
| :--- | :---: | :---: | :---: | :---: |
| **Trước tinh chỉnh (Run gốc ấm máy)** | — | **`9.427,91 ms`** (`9427.91 ms`) | — | FAIL (`> 5,000 ms`) |
| **Trung gian (Sau PR #24)** | — | **`5.445,09 ms`** (`5445.09 ms`) | — | FAIL (`> 5,000 ms`) |
| **Sau PR #25 — Suite JSON (`poc_p4_a_1797571053`)** | `1.158,97 ms` (`1158.967 ms`) | **`1.880,66 ms`** (`1880.656 ms`) | `2.167,40 ms` (`2167.396 ms`) | **PASS** |
| **Sau PR #25 — Pytest (`test_p4_latency_late_72h.py`)** | `1.670,66 ms` (`1670.662 ms`) | **`2.937,36 ms`** (`2937.355 ms`) | `3.206,05 ms` (`3206.054 ms`) | **PASS** |

- **Tài nguyên cụm sau tinh chỉnh:** RAM Worker duy trì ổn định trong dải **`64,9%–76,4%`** (sau P4: `worker-1=66.34%`, `worker-2=64.92%`; đỉnh P2: `66.76%` / `71.42%`; `driver=75.03%–76.15%`, đều `< 85%`), **`OOMKilled=false` (`7/7` container)**.
