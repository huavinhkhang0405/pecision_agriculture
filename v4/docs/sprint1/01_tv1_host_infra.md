# Phiếu Nhiệm vụ & Cổng Nghiệm thu Sprint 1 — TV1 (Host, Hạ tầng Docker & Tích hợp)

- **Người phụ trách:** TV1 (`@huavinhkhang0405`) — Tech Lead / Host Admin
- **Nhánh làm việc:**
  - Mốc **T+0h–T+2h (Bootstrap):** Dựng CI + Branch Protection + cập nhật `.github/CODEOWNERS` lên `feat/v4-lean-lakehouse`.
  - Mốc **T+2h–T5:** Phát triển hạ tầng trên nhánh `feat/s1-tv1-host-infra` → mở PR về `feat/v4-lean-lakehouse`.

---

## 1. Phạm vi & Sở hữu Tệp (`CODEOWNERS`)

- **ĐƯỢC PHÉP tạo / chỉnh sửa:**
  - `.github/workflows/v4-ci.yml`, `.github/CODEOWNERS` *(riêng TV1)*
  - `v4/.env.example`
  - `v4/docker-compose.yml`, `v4/Dockerfile.spark`, `v4/requirements-streaming.txt`
  - `v4/configs/fairscheduler.xml`
  - `v4/src/streaming/app.py`
  - `v4/scripts/download_jars.sh`, `v4/scripts/preflight_check.sh`, `v4/scripts/reset_poc_volumes.sh`
- **CẤM chỉnh sửa:**
  - Mọi tệp V1–V3 ngoài `v4/` (`src/`, `configs/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`, `tests/`).
  - Các tệp thuộc sở hữu TV2–TV5 (`v4/configs/schemas/`, `v4/src/simulator/`, `v4/src/streaming/q1..q3/maint/state_machine_core.py`, `v4/src/ml_batch/`, `v4/sql/`, `v4/grafana/`, `v4/tests/poc/`).
  - Tuyệt đối không commit file `.jar` thật trong `v4/opt/jars/` (chỉ giữ `.gitkeep`) và không commit `v4/.env`.

---

## 2. INPUT Bắt buộc

1. **Tài liệu Sprint 0 & Kiến trúc:**
   - `docs/v4_audit/01_hardware_env_audit.md` (ngưỡng Host: Windows 11, WSL2 `6.3 GiB` RAM, `1.0 GiB` Swap, `>= 30 GB` trống ổ `C:`, Docker `28.3.3`, cổng `5432` bị `postgresql-x64-17` chiếm).
   - `docs/v4_audit/03_v4_feasibility_risks.md` (6 JAR offline, `SPARK_DAEMON_MEMORY=128m`, `RocksDBStateStoreProvider`, `KAFKA_LOG_SEGMENT_BYTES=33554432`, `json-file` anchor, `fairscheduler.xml`).
   - `docs/v4_audit/04_upgrade_execution_plan.md` (cây thư mục `v4/` & tiêu chí PoC P1).
   - `.gitignore`, `.gitattributes`, `.github/CODEOWNERS`, `.github/pull_request_template.md`.
2. **Hợp đồng Gate 1A từ thành viên (mốc T+2h):**
   - Từ **TV2:** `telemetry.v4.json`, `v4/tests/fixtures/sample_telemetry.jsonl` (để chạy smoke test Simulator → Kafka).
   - Từ **TV5:** `v4/sql/01_init_schema.sql` (mount vào `/docker-entrypoint-initdb.d/` của `postgres` trong `docker-compose.yml`).
3. **Môi trường Host TV1:** Đã hoàn tất Pre-flight (`C:` trống `>= 35–50 GB`, `.wslconfig` `memory=6656MB`, `processors=4`, `swap=1GB`, `sparseVhd=true`, Docker WSL2 Integration bật).

---

## 3. OUTPUT Bắt buộc

### Giai đoạn A — Mốc T+0h–T+2h (Mở khóa toàn nhóm)
1. **`.github/workflows/v4-ci.yml`** (chạy `< 2 phút` trên `ubuntu-latest`, trigger `pull_request` vào `feat/v4-lean-lakehouse`):
   - **Job 1 (`boundary-and-hygiene`):** Chặn PR nếu đổi file ngoài `v4/` (ngoại lệ `.github/` chỉ cho phép `@huavinhkhang0405`); chặn mọi file `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`.
   - **Job 2 (`python-lint-and-config` — Python `3.11`):** Chạy `ruff check --select E9,F63,F7,F82 v4/src v4/tests` (KHÔNG ép formatter `black`/`flake8` full); kiểm tra cú pháp toàn bộ JSON/YAML trong `v4/configs/` và `v4/tests/fixtures/` (`json.load` / `yaml.safe_load`).
   - **Job 3 (`unit-tests` — Python `3.11`):** Cài dependencies nhẹ (`pytest pyyaml jsonschema pandas==2.2.3 pyarrow==16.1.0 numpy==1.26.4`) và chạy `pytest v4/tests/unit` (KHÔNG chạy `v4/tests/poc` trên CI).
   - **Job 4 (`sql-and-compose`):** Bật service `postgres:16-alpine` chạy `v4/sql/01_init_schema.sql` (nếu file tồn tại), xác minh có phân vùng `D-2..D+7` + `DEFAULT` và view `valve_command` chuyển `> 60s -> OFF`; chạy `docker compose -f v4/docker-compose.yml config -q` (nếu file tồn tại).
   - **CẤM tuyệt đối trên CI:** Không `docker build` `Dockerfile.spark`, không tải 6 JAR, không chạy Spark/Kafka hay PoC P1–P7.
2. **GitHub Branch Protection trên `feat/v4-lean-lakehouse`:** Bật `Require a pull request before merging` + `Require status checks to pass before merging` (trỏ tới các job của `v4-ci.yml`) + `Require review from Code Owners`.
3. **`.github/CODEOWNERS`:** Thay `@tv2..@tv5` bằng GitHub username thật và bổ sung đường dẫn mới phát sinh (`/.github/`, `/v4/.env.example`, `/v4/src/streaming/state_machine_core.py`, `/v4/tests/unit/`, `/v4/tests/fixtures/`).

### Giai đoạn B — Mốc T+2h–T5 (Hạ tầng Lean Edition & App Skeleton)
4. **`v4/.env.example`:** Mẫu biến môi trường cho PostgreSQL (`POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_PORT=5433`), Kafka (`KAFKA_BOOTSTRAP_SERVERS=kafka:29092`), đường dẫn Shared Volume `/data/lakehouse`.
5. **`v4/scripts/download_jars.sh`** (chuẩn `LF`, `chmod +x`, idempotent): Tải đúng 6 JAR từ Maven Central vào `v4/opt/jars/`:
   - `delta-spark_2.12-3.2.1.jar`
   - `delta-storage-3.2.1.jar`
   - `spark-sql-kafka-0-10_2.12-3.5.3.jar`
   - `spark-token-provider-kafka-0-10_2.12-3.5.3.jar`
   - `kafka-clients-3.4.1.jar`
   - `commons-pool2-2.11.1.jar`
6. **`v4/scripts/preflight_check.sh`** & **`v4/scripts/reset_poc_volumes.sh`:** Kiểm tra RAM WSL2, dung lượng trống, cổng `3000`/`5433`, trạng thái Docker trước khi chạy PoC; dọn volume Kafka/Delta/PG giữa các tuần để giữ đĩa `< 5.5 GB`.
7. **`v4/requirements-streaming.txt`:** Ghim đúng phiên bản Python 3.11:
   `pyspark==3.5.3`, `delta-spark==3.2.1`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `confluent-kafka==2.5.3`.
8. **`v4/Dockerfile.spark`:** Base `apache/spark:3.5.3-python3`, kiểm tra/ép Python `3.11`, cài `requirements-streaming.txt` (`--no-cache-dir`), `COPY opt/jars/*.jar /opt/jars/`, tạo & cấp quyền ghi UID `185` (`spark`) cho `/data/lakehouse`, khóa `PYSPARK_PYTHON` & `PYSPARK_DRIVER_PYTHON`.
9. **`v4/configs/fairscheduler.xml`:** 3 pool bắt buộc: `fast` (`FAIR`, `weight=100`, `minShare=1`), `ingest_silver` (`FAIR`, `weight=2`, `minShare=0`), `maint` (`FIFO`, `weight=1`, `minShare=0`).
10. **`v4/docker-compose.yml`:** Dùng logging anchor `x-logging: &default-logging` (`json-file`, `max-size: "10m"`, `max-file: "2"`) cho **100% service**, Shared Volume `/data/lakehouse` mount đồng nhất trên Driver + 2 Workers, và đúng ngân sách tài nguyên:
    - `kafka` (KRaft `3.7.x`, `mem_limit: 768m`, `4` partitions cho `sensor_data`, `KAFKA_LOG_SEGMENT_BYTES=33554432`, `KAFKA_LOG_SEGMENT_MS=1800000`, retention `2h` / `134217728` = `128 MB`)
    - `spark-master` (`mem_limit: 320m`)
    - `spark-driver` (`mem_limit: 1408m`, `-Xmx640m`, gắn `fairscheduler.xml`, `RocksDBStateStoreProvider`)
    - `spark-worker-1` & `spark-worker-2` (`mem_limit: 1472m`/Worker, `1` core, `SPARK_DAEMON_MEMORY=128m`, `-Xmx512m`, `memoryOverhead=384m`)
    - `postgres` (`postgres:16-alpine`, `mem_limit: 448m`, port `5433:5432`, `shared_buffers=96MB`, `max_wal_size=128MB`, mount `v4/sql/01_init_schema.sql`)
    - `grafana` (`grafana/grafana-oss:11.x`, `mem_limit: 256m`, port `3000:3000`, mount `v4/grafana/provisioning/` & `dashboards/`)
    - `simulator` (`mem_limit: 256m`, profile hoặc command chạy Simulator TV2)
11. **`v4/src/streaming/app.py`:** Khởi tạo `SparkSession` duy nhất (Delta extensions, `RocksDBStateStoreProvider` + `compactOnCommit=true`, `fairscheduler.xml`, `/opt/jars/*.jar`), kích hoạt Q1 (`1.5s`, pool `fast`), Q2 (pool `ingest_silver`), Q3 (pool `ingest_silver`, `maxBytesPerTrigger=8m`) và thread `maint` dùng `spark.newSession()` (`shuffle.partitions=32`, pool `maint`).

---

## 4. Cổng Nghiệm thu 3 Lớp (Acceptance Criteria)

### Lớp 1 — Kiểm tra Tự động trên GitHub Actions CI (`v4-ci.yml`)
- `docker compose -f v4/docker-compose.yml config -q` trả về exit code `0`.
- `ruff check --select E9,F63,F7,F82 v4/src v4/tests` trả về exit code `0`.
- Kiểm tra boundary & hygiene PASS (`0` file ngoài `v4/` trừ `.github/`, `0` file `.jar`/`.env`).
- Trạng thái check CI toàn repo **XANH** (`< 2 phút`).

### Lớp 2 — Checklist Tự rà soát & Review PR của TV2–TV5
- **Tự rà soát hạ tầng TV1:**
  1. `Dockerfile.spark` có `chown -R 185:185 /data/lakehouse` (hoặc cấp quyền ghi UID `185`) khớp với user chạy Spark trên Driver & 2 Workers.
  2. `KAFKA_LOG_SEGMENT_BYTES=33554432` và `KAFKA_LOG_SEGMENT_MS=1800000` đã khai báo cho `kafka`.
  3. Mọi service trong `v4/docker-compose.yml` đều kế thừa `<<: *default-logging` (`10m × 2`).
  4. `app.py` bật `spark.scheduler.mode=FAIR`, trỏ đúng `/opt/configs/fairscheduler.xml` (hoặc đường dẫn mount tương ứng) và gọi `spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider`.
- **Trách nhiệm Review PR TV2–TV5:** TV1 chỉ mở diff và review Lớp 2 cho PR của TV2–TV5 **sau khi CI đã XANH**.

### Lớp 3 — Kiểm chứng Tích hợp trên Máy Host (Gate 1C)
Chạy trên máy Host TV1 sau khi merge đủ 5 PR vào `feat/v4-lean-lakehouse`:
1. `./v4/scripts/preflight_check.sh` và `./v4/scripts/download_jars.sh` → đủ **6 JAR** trong `v4/opt/jars/`.
2. `docker compose -f v4/docker-compose.yml up -d --build` → tất cả container `Up (healthy/running)`.
3. Chạy `pytest -m poc v4/tests/poc/test_p1_ram_oom_maint.py` trong 30 phút @ 50 msg/s + `maint` mỗi 5 phút:
   - `docker inspect` xác nhận **`OOMKilled=false`** trên `100%` container.
   - `docker stats --no-stream` tổng RSS container nằm gọn trong ngân sách WSL2 `6.3 GiB`.
   - `docker system df` + kích thước Shared Volume `< 5.5 GB`, Kafka log segment roll ở mức `32 MB`.

### Điều kiện Loại trực tiếp (Auto-Reject)
- Đẩy file `.jar` hoặc `.env` thật lên Git; sửa mã nguồn V1–V3; chạy CI quá 2 phút do nhồi `docker build Dockerfile.spark` hoặc chạy Spark lên GitHub Actions; thiếu `SPARK_DAEMON_MEMORY=128m` hoặc `KAFKA_LOG_SEGMENT_BYTES=33554432`.
