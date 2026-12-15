# Phiếu Nhiệm vụ & Cổng Nghiệm thu I-O-V — TV1 (Host Infra, CI, PostgreSQL & Spark App)

- **Vai trò**: Core Dev 1 / Tech Lead (`@huavinhkhang0405`)
- **Mục tiêu Sprint 1**: Dựng CI 2 giờ đầu (**Gate 1A**), chốt schema PostgreSQL động, dựng cụm Docker Lean Edition trên máy Host (`WSL2 6.3 GiB RAM`, `1.0 GiB Swap`, `30 GB` trống ổ `C:`, `Docker 28.3.3`), review PR của TV2/TV3 (**Gate 1B**) và chạy thông **PoC P1** (**Gate 1C**).

---

## 1. Phạm vi & Nhánh Git

- **Nhánh làm việc**: Tích hợp trực tiếp trên `feat/v4-lean-lakehouse` (hoặc mở nhánh ngắn `feat/s1-tv1-host-infra` merge vào `feat/v4-lean-lakehouse`).
- **Thư mục / Tệp ĐƯỢC PHÉP sửa**:
  - `.github/workflows/v4-ci.yml`, `.github/CODEOWNERS`
  - `v4/docker-compose.yml`, `v4/Dockerfile.spark`, `v4/requirements-streaming.txt`
  - `v4/configs/fairscheduler.xml`
  - `v4/sql/01_init_schema.sql`
  - `v4/scripts/download_jars.sh` (và các script hỗ trợ hạ tầng trong `v4/scripts/`)
  - `v4/src/streaming/app.py`
  - `v4/tests/poc/test_p1_ram_oom_maint.py`
- **Tệp CẤM sửa**:
  - Toàn bộ mã nguồn & dữ liệu V1–V3 (`src/`, `configs/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`, `tests/`, `data/`).
  - Các tệp thuộc sở hữu của TV2 (`telemetry.v4.json`, `contract_validator.py`, `state_machine_core.py`, `q1..q3`, `maint_worker.py`) và TV3 (`stations_500.yaml`, `kafka_telemetry_sim.py`, `v4/src/ml_batch/*`).

---

## 2. INPUT Bắt buộc (Đầu vào & Kế thừa từ V1–V3)

### 2.1. Bảng Kế thừa & Nâng cấp từ V1–V3

| Tệp nguồn V1–V3 | Đích trong `v4/` / `.github/` | Điểm cần chỉnh sửa cụ thể |
| --- | --- | --- |
| `docker-compose.lite.yml` | `v4/docker-compose.yml` | Nâng cấp từ 1 container Kafka (`1024M`) sang cụm Lean Edition đầy đủ: Kafka KRaft `3.7.x`, Spark Master, Spark Driver, 2 Spark Workers, PostgreSQL `16-alpine` (`5433:5432`), Grafana `11.x` (`3000:3000`); áp dụng logging `json-file` (`10m × 2`) cho 100% service. |
| `requirements.txt` | `v4/requirements-streaming.txt` | Bỏ các gói EDA/NetCDF/PyTorch cũ; ghim đúng 9 gói chạy streaming trên **Python 3.11**: `pyspark==3.5.3`, `delta-spark==3.2.1`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `confluent-kafka==2.5.3`. |
| `.github/CODEOWNERS` | `.github/CODEOWNERS` | Cập nhật rút gọn về đúng **3 Core Devs** (`TV1` `@huavinhkhang0405`, `TV2`, `TV3`) để không nghẽn duyệt PR ở Sprint 1. |

### 2.2. Hợp đồng & Đầu vào từ Thành viên khác
- **Mốc Gate 1A (T+2h)**: Nhận `telemetry.v4.json`, `v4_contract.yaml` từ TV2 và `stations_500.yaml`, `sample_telemetry.jsonl`, mock `forecasts/date=YYYY-MM-DD.json` từ TV3 để gắn vào `v4/docker-compose.yml` và test CI.
- **Mốc Gate 1B (Sáng T5)**: Nhận code streaming (`contract_validator.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`) từ TV2 và simulator (`kafka_telemetry_sim.py`) từ TV3 để ghép vào `app.py` và chạy Gate 1C.
- **Môi trường Host TV1**: WSL2 `6.3 GiB` RAM, `1.0 GiB` Swap, `30 GB` trống ổ `C:`, Docker `28.3.3`, Python 3.11 (dựng venv/CI chuẩn 3.11, không chạy Spark trên Python 3.14).

---

## 3. OUTPUT Bắt buộc (Sản phẩm bàn giao)

### Mốc Gate 1A (T+0h–T+2h)
1. **`.github/workflows/v4-ci.yml`** (chạy `< 2 phút`, bật Branch Protection chặn merge nếu đỏ):
   - Bước 1: Kiểm tra diff PR chỉ đụng `v4/` (ngoại lệ `.github/` chỉ TV1) và **chặn tuyệt đối** `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`.
   - Bước 2: Cài Python **3.11**, chạy `ruff check --select E9,F63,F7,F82 v4/src v4/tests` (không ép style/formatter).
   - Bước 3: Validate cú pháp toàn bộ JSON/YAML trong `v4/configs/` và `v4/tests/fixtures/`.
   - Bước 4: Chạy `pytest` trên Python 3.11 cho các unit test độc lập không cần Spark/Kafka.
   - Bước 5: Khởi động service `postgres:16-alpine` trên runner, chạy `v4/sql/01_init_schema.sql`, xác minh sinh phân vùng động `D-2..D+7` + `DEFAULT` và kiểm tra view `valve_command` trả `'OFF'` khi `now() - last_event_time > interval '60 seconds'`; chạy `docker compose -f v4/docker-compose.yml config`.
   - **Cấm trên CI**: Không build `Dockerfile.spark`, không tải 6 JAR, không chạy cụm Spark/Kafka hoặc PoC P1–P7.
2. **`.github/CODEOWNERS`**: Phân quyền rõ cho 3 Core Devs (`TV1`, `TV2`, `TV3`), xóa placeholder chưa dùng ở Sprint 1 gây nghẽn merge.
3. **`v4/sql/01_init_schema.sql`**:
   - Bảng `realtime_decisions` (`PARTITION BY RANGE (raw_event_time)`), khóa chính `(event_uuid, raw_event_time)`, toàn bộ cột thời gian dùng `TIMESTAMPTZ` (UTC).
   - Khối `DO $$ ... END $$;` sinh phân vùng động theo UTC từ `CURRENT_DATE - 2` đến `CURRENT_DATE + 7` + phân vùng `DEFAULT` (**không** hardcode ngày tĩnh).
   - Bảng `station_current_status` (`station_id` PK, `last_event_time TIMESTAMPTZ`, `raw_command`, `ec_w`, `ec_e_72h`, `vwc`, `updated_at TIMESTAMPTZ`).
   - View `valve_command`: trả `effective_command = 'OFF'` và `is_failsafe_expired = true` nếu `now() - last_event_time > interval '60 seconds'`.

### Mốc Gate 1C (T5–T6 trên Host TV1)
4. **`v4/scripts/download_jars.sh`**: Tải đúng **6 JAR offline** vào `v4/opt/jars/` (không commit `.jar` lên Git):
   - `delta-spark_2.12-3.2.1.jar`, `delta-storage-3.2.1.jar`
   - `spark-sql-kafka-0-10_2.12-3.5.3.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.3.jar`
   - `kafka-clients-3.4.1.jar`, `commons-pool2-2.11.1.jar`
5. **`v4/Dockerfile.spark`** & **`v4/requirements-streaming.txt`**:
   - Base `apache/spark:3.5.3-python3`, cài `requirements-streaming.txt`, copy `v4/opt/jars/*.jar` vào `/opt/jars/`, cấp quyền ghi cho UID `185` (`spark`) tại Shared Volume `/data/lakehouse`.
6. **`v4/configs/fairscheduler.xml`**:
   - Pool `fast` (`FAIR`, `weight=100`, `minShare=1`); `ingest_silver` (`FAIR`, `weight=2`, `minShare=0`); `maint` (`FIFO`, `weight=1`, `minShare=0`).
7. **`v4/docker-compose.yml`**:
   - Anchor `x-logging: &default-logging` (`json-file`, `max-size: "10m"`, `max-file: "2"`) gắn cho **100% service**.
   - **Kafka KRaft `3.7.x`**: `mem_limit: 768m`, tạo sẵn topic `sensor_data` với `4` partitions, `KAFKA_LOG_SEGMENT_BYTES=33554432`, `KAFKA_LOG_SEGMENT_MS=1800000`, `KAFKA_LOG_RETENTION_HOURS=2`, `KAFKA_LOG_RETENTION_BYTES=134217728`.
   - **Spark Master**: `320m`.
   - **Spark Driver**: `1408m`, `-Xmx640m`, cấu hình `RocksDBStateStoreProvider` & `fairscheduler.xml`.
   - **2 Spark Workers**: `1472m`/Worker, `1` core/Worker, `SPARK_DAEMON_MEMORY=128m`, `-Xmx512m`, `memoryOverhead=384m`, mount chung `/data/lakehouse` quyền UID `185`.
   - **PostgreSQL `16-alpine`**: `448m`, port `5433:5432`, `shared_buffers=96MB`, `max_wal_size=128MB`, tự mount `v4/sql/01_init_schema.sql`.
   - **Grafana `11.x`**: `256m`, port `3000:3000` (sẵn sàng healthcheck).
8. **`v4/src/streaming/app.py`**:
   - Khởi tạo 1 `SparkSession` duy nhất (`RocksDBStateStoreProvider`, `fairscheduler.xml`), kích hoạt 3 Streaming Queries (`Q1` trigger `1.5s`, `Q2` Bronze + đầu mối DLQ duy nhất + `.coalesce(1)`, `Q3` Silver `maxBytesPerTrigger=8m`) và thread `maint` dùng `spark.newSession()` (`spark.sql.shuffle.partitions=32`).
9. **`v4/tests/poc/test_p1_ram_oom_maint.py`**:
   - Chạy simulator `50 msg/s` liên tục, kích hoạt `maint` (`spark.newSession()`), thu thập `docker stats --no-stream`, kiểm tra `OOMKilled=false` và kiểm tra dung lượng đĩa/segment Kafka.

---

## 4. Cổng Nghiệm thu 3 Lớp (Chỉ PASS khi đạt 100%)

### Lớp 1 — GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src v4/tests` -> exit code `0`.
- `docker compose -f v4/docker-compose.yml config` -> exit code `0`.
- Service `postgres:16-alpine` thực thi `v4/sql/01_init_schema.sql` -> tạo đủ phân vùng `D-2..D+7` + `DEFAULT`, query `valve_command` với `last_event_time = now() - interval '65 seconds'` trả `effective_command = 'OFF'` (exit code `0`).

### Lớp 2 — Review Logic (TV1 tự kiểm & chéo trên Diff)
1. `01_init_schema.sql` dùng hoàn toàn `TIMESTAMPTZ` và `DO $$ ... END $$;` động, không có ngày tĩnh dạng `'2026-12-15'`.
2. `docker-compose.yml` không bỏ sót anchor logging trên bất kỳ service nào, có `KAFKA_LOG_SEGMENT_BYTES=33554432`, `SPARK_DAEMON_MEMORY=128m`, và UID `185` ghi được `/data/lakehouse`.
3. `app.py` dùng đúng 1 `SparkSession` cho Q1/Q2/Q3 và cấp `spark.newSession()` riêng cho `maint` (`shuffle.partitions=32`).

### Lớp 3 — Host Integration (Gate 1C trên máy TV1)
- Chạy `bash v4/scripts/download_jars.sh` -> đủ 6 file `.jar` trong `v4/opt/jars/`.
- Chạy `docker compose -f v4/docker-compose.yml up -d --build` và `python v4/tests/poc/test_p1_ram_oom_maint.py`:
  - `docker inspect --format '{{.Name}} OOMKilled={{.State.OOMKilled}}' $(docker ps -q)` -> **100% `OOMKilled=false`**.
  - `docker stats --no-stream` -> tổng RSS các container nằm gọn trong ngân sách WSL2 `6.3 GiB` không thrash swap.
  - Tổng dung lượng đĩa Docker + volume dự án **< 5.5 GB**; Kafka log segment xoay đúng ngưỡng **32 MB**.
  - Luồng `maint` hoàn tất không đóng băng Q1 hoặc làm sập Driver.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI `v4-ci.yml` đỏ hoặc cố tình chạy build/tải JAR trên GitHub Actions.
- Chạm tệp ngoài `v4/` (trừ `.github/workflows/v4-ci.yml` và `.github/CODEOWNERS`).
- Commit `.jar`, `.nc`, `.parquet`, `.joblib`, `.env` lên Git.
- Hardcode ngày phân vùng tĩnh trong `01_init_schema.sql`.
