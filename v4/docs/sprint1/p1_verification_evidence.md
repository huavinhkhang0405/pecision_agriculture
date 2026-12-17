# Báo cáo Bằng chứng Kiểm chứng PoC P1 (Gate 1C)

Tài liệu chốt bằng chứng kiểm chứng PoC P1 từ Sprint 1 theo yêu cầu bàn giao Gate 2B (Task 5.1 — TV5).

## 1. Môi trường thử nghiệm & Mốc kiểm chứng
- **Nhánh:** `feat/v4-lean-lakehouse`
- **Commit / Tag:** `9547256` (tag `s1-poc-p1-verified`)
- **Kết quả tổng quan:** PASS 6/6 cổng
- **Lệnh kiểm thử:** `pytest -v v4/tests/poc/test_p1_ram_oom_maint.py` → `4 passed in 40.89s` (exit `0`)

## 2. Trạng thái & RAM cụm Docker (`docker stats` & `docker inspect`)
Tất cả 7 container chính đang chạy ổn định, xác nhận **`OOMKilled=false` 100%** (2 container init đã thoát sạch với mã `0`):

| Container | Status | OOMKilled | Mem Usage / Limit | Mem % |
| :--- | :--- | :--- | :--- | :--- |
| `v4-spark-driver` | running | false | 957.2 MiB / 1.375 GiB | 67.99% |
| `v4-spark-worker-1` | running | false | 962.5 MiB / 1.438 GiB | 65.39% |
| `v4-spark-worker-2` | running | false | 931.7 MiB / 1.438 GiB | 63.30% |
| `v4-kafka` | running | false | 351.8 MiB / 768 MiB | 45.80% |
| `v4-spark-master` | running | false | 209.6 MiB / 320 MiB | 65.49% |
| `v4-grafana` | running | false | 101.3 MiB / 256 MiB | 39.57% |
| `v4-postgres` | running | false | 42.17 MiB / 448 MiB | 9.41% |
| `v4-lakehouse-init` | exited (0) | false | — | — |
| `v4-kafka-init` | exited (0) | false | — | — |

## 3. Tài nguyên Host, Đĩa & Kafka / PostgreSQL
- **Host RAM / Swap (đang tải):** `4.9 GiB / 6.3 GiB` (trống `1.4 GiB`), Swap `136 MiB / 1.0 GiB`
- **Host RAM (sau teardown):** `1.6 GiB / 6.3 GiB` (trống `4.7 GiB`)
- **Tổng dung lượng đĩa V4.0:** `4.02 GB` (`3.82 GB` images + `196.4 MB` volumes; `/data/lakehouse` = `5.21 MB`) → **Đạt chuẩn `< 5.5 GB`**
- **Dung lượng đĩa Host (`/mnt/c`):** trống `14 GB`
- **Kafka log segment:** `32 MB` (`KAFKA_LOG_SEGMENT_BYTES=33554432`, `segment.bytes=33554432`)
- **PostgreSQL:**
  - `realtime_decisions` = `3,250` dòng (`_default` = `0`)
  - `station_current_status` = `500` trạm
  - `valve_command` = `500` trạm

## 4. Bằng chứng luồng `maint` (`spark.newSession()` & `SIGUSR1`)
Dữ liệu ghi nhận từ `maint_status.json` cho thấy luồng bảo trì chạy độc lập trên session con (`spark.newSession()`) với `shuffle.partitions=32` khi kích hoạt `SIGUSR1` mà không làm treo Q1 hay các luồng streaming chính:
- `maint_shuffle_partitions`: `"32"`
- `main_shuffle_partitions`: `"4"`
- Trạng thái Bronze & Silver: `OPTIMIZED_AND_VACUUMED` (~`34.5s`)
- Trạng thái các luồng streaming: `q1_fast_path=true`, `q2_bronze_dlq=true`, `q3_silver=true`

## 5. Xác nhận an toàn
- Số liệu khớp với nhật ký thực đo từ TV1.
- Không chứa thông tin nhạy cảm từ `.env`.
