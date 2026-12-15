# Phase 4: Kết luận Go/No-Go & Bản thiết kế Triển khai Nâng cấp V4.0 Lean Edition

- **Ngày lập kế hoạch**: `2026-12-15` | **Chế độ**: Chỉ đọc (Read-only — chưa chỉnh sửa mã nguồn hệ thống)
- **Tài liệu đầu vào duy nhất**:
  1. [`docs/v4_audit/01_hardware_env_audit.md`](./01_hardware_env_audit.md)
  2. [`docs/v4_audit/02_codebase_gap_analysis.md`](./02_codebase_gap_analysis.md)
  3. [`docs/v4_audit/03_v4_feasibility_risks.md`](./03_v4_feasibility_risks.md)

> **Quyết định Kiến trúc Áp dụng (Chốt theo khuyến nghị Phase 2 & 3 — AD-01/02/03 Phương án A)**:
> Tách nhánh & thư mục `v4/` thuần **V4.0 Lean Edition** (PySpark 1 App / 3 Queries + `maint`, Delta Lake 3.2, `scikit-learn`, PostgreSQL 16 + Grafana); kế thừa trực tiếp lõi công thức FAO-56 ET0 / metrics và refactor bộ crawler ERA5-Land sang Bến Tre – Trà Vinh (`2019–2024`); giữ nguyên toàn bộ mã nguồn, bộ test và báo cáo V1–V3 (An Giang – Đồng Tháp, `java-dl4j/`, PyTorch LSTM, Web Node.js/SQLite, Wokwi ESP32) trên nhánh legacy để không làm vỡ hệ thống cũ. *(Nếu sau này muốn mở rộng Hybrid giữ Node.js GIS ở cổng `3001`, có thể đọc từ PostgreSQL 16 mà không đụng lõi V4.0).*

---

## 1. Kết luận Go / No-Go & Pre-flight Checklist Bắt buộc

### 1.1. Phán quyết chính thức: **`CONDITIONAL GO`** *(NO-GO ngay lập tức trên hiện trạng; GO sau khi hoàn tất Pre-flight)*

Dựa trên bằng chứng kiểm toán trực tiếp từ Phase 1–3, kiến trúc **V4.0 Lean Edition** khả thi về mặt thiết kế hệ thống phân tán (`LogAppendTime`, 1 đầu mối DLQ, 1 Spark App tránh xung đột `_delta_log`, view `valve_command` fail-safe `> 60s`), nhưng **KHÔNG THỂ triển khai ngay** do **5 nút thắt chặn cứng** sau:

| Hạng mục | Thực tế đo được (Phase 1–3) | Ngưỡng bắt buộc để `GO` | Mức độ |
| --- | --- | --- | --- |
| **Ổ đĩa Host (`C:`)** | Trống **`6.75 GB`** / `455.9 GB` (`98.5%` đầy); `.vhdx` non-sparse `45.73 GiB`, `hiberfil.sys` `6.29 GB` | Trống tối thiểu **`≥ 35–50 GB`** (`50–60 GB` khuyến nghị) | **BLOCKER (`BLOCKED_BY_DISK`)** |
| **WSL2 `.wslconfig`** | `memory=4GB` (`3.8 GiB` thực nhận), `swap=8GB`, thiếu `sparseVhd=true` | `memory=6656MB` (~`6.5 GB`, tối thiểu `6GB` nếu WSL sạch), `processors=4`, `swap=1GB`, `sparseVhd=true` | **BLOCKER (`BLOCKED_BY_WSL_CONFIG`)** |
| **Docker Desktop & WSL2** | `docker-desktop` Stopped, `AutoStart=false`, chưa bật WSL2 Integration cho `Ubuntu`; `docker_data.vhdx` cũ `16.72 GiB` | Docker Engine chạy ổn định, `docker info` & `docker compose` chạy được từ Ubuntu WSL2 | **BLOCKER** |
| **Xung đột Cổng & RAM Host** | Cổng `5432` bị `postgresql-x64-17` (PID `7264`) chiếm; RAM Host trống `5.04 GB` / `15.73 GB`; 5 DB Windows + WSL nền (`1.2 GiB`) | Dừng 5 dịch vụ DB Windows khi benchmark (và map `5433:5432` cho PG16); tắt tiến trình WSL nặng (`agy`/`node`/`cgc`) khi đo tải | **HIGH** |
| **Runtime Host `.venv`** | `Python 3.14.4`, `numpy 2.5.3`, `pandas 3.0.5`, `pyarrow 25.0.1` (vỡ `cloudpickle`/Arrow của PySpark `3.5.x`) | Cô lập **100% Spark Driver/Workers & Simulator** trong Docker `apache/spark:3.5.3-python3` + đủ **6 JAR** trong `/opt/jars` | **HIGH** |

### 1.2. Các Tinh chỉnh Kiến trúc Bắt buộc Áp dụng từ Phase 3 (Design Controls)

Để không trượt PoC vì OOMKilled, Head-of-Line Blocking hoặc vỡ trần đĩa `< 5.5 GB`, toàn bộ thiết kế `v4/` phải khóa cứng 5 kiểm soát sau:
1. **Kafka Storage Cap**: Đặt `KAFKA_LOG_SEGMENT_BYTES=33554432` (`32 MB` thay vì `1 GB` mặc định), `KAFKA_LOG_SEGMENT_MS=1800000`, `KAFKA_LOG_RETENTION_HOURS=2`, `KAFKA_LOG_RETENTION_BYTES=134217728` (`128 MB/part`), và `json-file` log cap `max-size: 10m`, `max-file: 2` cho **100% service**.
2. **Spark Memory & State Store**: Đặt `SPARK_DAEMON_MEMORY=128m` trên Workers, `spark.driver.memory=640m`, `spark.executor.memory=512m`, `spark.executor.memoryOverhead=384m`, và chuyển sang **`RocksDBStateStoreProvider`** (`compactOnCommit=true`) để giảm áp lực Heap JVM `512 MB` khi Q1 + Q3 cùng chạy. *(Dev thường ngày có thể dùng 1 Worker `2.2 GB`; kịch bản HA dùng 2 Workers `1472m` mỗi Worker).*
3. **Chống Head-of-Line Blocking trên 2 Slot CPU**: Cấu hình tường minh `fairscheduler.xml` (`fast` `weight=100, minShare=1`; `ingest_silver` `weight=2, minShare=0`; `maint` `FIFO, weight=1, minShare=0`), đặt `Q1 Trigger("1.5 seconds")`, hạ `Q3 maxBytesPerTrigger=8m` (benchmark đối chứng với `16m`), và chạy `maint` lệch pha.
4. **An toàn State Machine Q1**: Không đặt Watermark trên Q1 (`GroupStateTimeout.NoTimeout`); sort tất định theo `(raw_event_time, kafka_offset)`; xóa mảng vòng 72 ô giờ **trước** khi cộng `min(dt, 60s)`; đọc `forecasts/date=YYYY-MM-DD.json` không bao giờ cache âm trạng thái `UNKNOWN`.
5. **An toàn PostgreSQL 16**: Trong `foreachBatch` của Q1, pre-dedup theo `station_id` (giữ bản `(raw_event_time, kafka_offset)` lớn nhất) trước `execute_values` vào `station_current_status` để tránh lỗi **`CardinalityViolation`**; dùng `DETACH PARTITION ... CONCURRENTLY` + `SET lock_timeout = '2000ms'` và giữ tối thiểu **3 ngày phân vùng (`D-1..D+1`)** để tránh bẫy `DEFAULT` partition.

### 1.3. Pre-flight Checklist (Thực hiện theo đúng thứ tự trước khi gõ dòng code đầu tiên)

1. **Bước PF-1 — Giải phóng ổ `C:` (PowerShell Admin trên Windows)**:
   ```powershell
   # Tắt hibernation (giải phóng ngay ~6.29 GB từ C:\hiberfil.sys)
   powercfg /h off
   ```
   *(Kết hợp Storage Sense / Disk Cleanup của Windows nếu vẫn cần thêm dung lượng trống).*

2. **Bước PF-2 — Cập nhật `.wslconfig` & bật Sparse VHD (PowerShell Admin trên Windows)**:
   ```powershell
   @"
   [wsl2]
   memory=6656MB
   processors=4
   swap=1GB
   sparseVhd=true
   "@ | Set-Content -Path "$env:USERPROFILE\.wslconfig" -Encoding ascii

   wsl --shutdown
   wsl --manage Ubuntu --set-sparse true
   ```

3. **Bước PF-3 — Dọn Docker cũ, bật WSL2 Integration & nén `docker_data.vhdx` (Windows + PowerShell)**:
   - Mở **Docker Desktop** -> `Settings` -> `Resources` -> `WSL Integration` -> bật **`Ubuntu`**.
   - Trong PowerShell / Ubuntu WSL2, kiểm tra và dọn sạch ảnh/volume tồn đọng từ tháng 11 (`16.72 GiB`):
     ```powershell
     docker system df -v
     docker system prune -a --volumes
     ```
   - Nếu `docker_data.vhdx` vẫn chiếm nhiều dung lượng trên ổ `C:`, thoát hoàn toàn Docker Desktop và chạy `diskpart`:
     ```text
     select vdisk file="C:\Users\DELL\AppData\Local\Docker\wsl\disk\docker_data.vhdx"
     compact vdisk
     exit
     ```
   - *(Trong Ubuntu WSL2)* Dọn cache Maven/Pip/HuggingFace cũ (`~3.5 GB` theo Phase 1) vì `java-dl4j/` không còn dùng trong V4.0:
     ```bash
     rm -rf ~/.m2/repository ~/.cache/pip ~/.cache/huggingface
     ```

4. **Bước PF-4 — Giải phóng RAM Host & cổng `5432` (PowerShell Admin trên Windows)**:
   ```powershell
   Stop-Service postgresql-x64-17, MSSQLSERVER, 'MSSQL$SQLEXPRESS', MongoDB, Redis
   ```
   *(Khi chạy benchmark nặng P1/P2/P4/P6, đóng bớt các tiến trình IDE/agent nền không cần thiết trong WSL2 để giữ overhead WSL2 dưới ~`0.7 GB`).*

5. **Bước PF-5 — Chốt mốc Git Legacy & tạo nhánh V4.0 (Ubuntu WSL2)**:
   ```bash
   git status
   git tag -a v3.0-legacy -m "Freeze V1-V3 An Giang-Dong Thap baseline before V4.0 Lean Edition"
   git checkout -b legacy/v3-angiang
   git checkout -b feat/v4-lean-lakehouse
   ```

#### Bảng Xác nhận Điều kiện Chuyển sang `GO`
- [ ] PowerShell báo ổ `C:` còn trống **≥ 35–50 GB**.
- [ ] Trong Ubuntu WSL2: `free -h` báo tổng RAM khả dụng **≥ 6.2 GiB** (`Swap` = `1.0 GiB`).
- [ ] Trong Ubuntu WSL2: `docker info` và `docker compose version` chạy thành công.
- [ ] Cổng `3000` và `5433` (hoặc `5432` sau khi dừng `postgresql-x64-17`) không bị tiến trình Windows chiếm giữ.
- [ ] Đang đứng trên nhánh `feat/v4-lean-lakehouse` sạch, `v3.0-legacy` đã được gắn tag.

---

## 2. Cấu trúc Thư mục & Chiến lược Nhánh Git cho V4.0

### 2.1. Chiến lược Nhánh Git (Không làm vỡ bộ test & báo cáo V1–V3)

| Nhánh / Tag | Vai trò | Quy tắc bảo toàn |
| --- | --- | --- |
| `v3.0-legacy` (Tag) & `legacy/v3-angiang` | Đóng băng toàn bộ hệ thống V1–V3 (An Giang – Đồng Tháp, 42 ô, `java-dl4j/`, PyTorch LSTM, Web Node.js/SQLite, Wokwi, `tests/` cũ) | **Bất biến**: Không bao giờ sửa code trên nhánh này; luôn chạy lại được `run_all.py` và `tests/verify_system_contracts.py` cho báo cáo đối chiếu V1–V3. |
| `feat/v4-lean-lakehouse` | Nhánh tích hợp chính của V4.0 Lean Edition (Bến Tre – Trà Vinh) | **Cô lập thư mục**: Toàn bộ code mới, Docker, SQL, Grafana, tests của V4.0 đặt trong **`v4/`**. Không sửa đè `configs/`, `src/`, `tests/` cũ ở thư mục gốc. |
| `feat/v4-w1-infra-p1` ... `feat/v4-w4-serving-p7-demo` | Nhánh tính năng theo từng tuần | Chỉ merge (`--no-ff`) về `feat/v4-lean-lakehouse` sau khi pass các bài PoC gate tương ứng của tuần đó. |

### 2.2. Bản đồ Kế thừa từ Mã nguồn Cũ

- **`REUSE_DIRECT` (Sao chép sạch hàm lõi vào `v4/src/ml_batch/`)**:
  - `calculate_fao56_et0` từ `src/features/build_features.py`
  - Các hàm đánh giá (`RMSE`, `MAE`, `NSE`, `R2`) từ `src/evaluation/metrics.py`
- **`REFACTOR_FOR_V4` (Viết lại/chuyển vùng trong `v4/`)**:
  - Crawler & preprocessor ERA5-Land (`crawl_era5_land.py`, `ERA5-Land/merge_and_process.py`, `src/data/make_dataset.py`) -> đổi bounding box Bến Tre – Trà Vinh, dải năm `2019–2024`, bỏ hardcode `era5land_angiang_*.nc` và `assert num_timestamps == 2922`.
  - Simulator (`src/simulation/iot_telemetry_generator.py`, `src/edge/edge_sensor_node.py`) -> sửa độ lệch field với schema, thêm Kafka Producer, sóng mặn bán nhật triều `EC_w`, `rain_flag`, burst `60k–360k` và injector trễ `10–90s`.
  - Data Contracts (`configs/schemas/*.json`, `configs/*.yaml`) -> đồng nhất kiểu `cell_id`/`station_id`, bổ sung `EC_w`, `VWC`, `rain_flag`, `event_uuid` không payload hash, biên `[-24h, +5s]`, ngưỡng mặn FAO-29 / TCVN 6773:2000.
- **`DEPRECATE_OR_ARCHIVE` (Giữ nguyên ở `legacy/v3-angiang`, không đưa vào `v4/`)**:
  - `java-dl4j/` (xung đột `Spark 3.5.0` vs `Delta 3.2.1`, `SLF4J`, off-heap `ND4J`), `src/models/train_single_lstm.py`, `models/*.pt`, `stitch_smart_irrigation_decision_platform/` (trùng cổng `3000` với Grafana), `firmware/`.

### 2.3. Cây Thư mục Chuẩn `v4/`

```text
pecision_agriculture/
├── (Code cũ V1–V3 giữ nguyên, không chạm vào trong quá trình build V4.0)
└── v4/
    ├── .env.example
    ├── docker-compose.yml              # Cụm Lean Edition: Kafka KRaft, Spark Master + 2 Workers + Driver, PG16, Grafana, Simulator
    ├── Dockerfile.spark                # Base apache/spark:3.5.3-python3 + pinned libs + /opt/jars
    ├── Dockerfile.ml                   # Python 3.11 + scikit-learn + pyarrow + cdsapi (chạy Batch ML tách biệt)
    ├── requirements-streaming.txt      # pyspark==3.5.3, delta-spark==3.2.1, pandas==2.2.3, pyarrow==16.1.0, numpy==1.26.4, psycopg2-binary==2.9.9, ...
    ├── requirements-ml.txt             # scikit-learn, pandas, numpy, pyarrow, netCDF4, xarray, pyyaml
    ├── opt/jars/                       # Đủ 6 JAR offline (delta-spark, delta-storage, spark-sql-kafka, token-provider, kafka-clients, commons-pool2)
    ├── configs/
    │   ├── fairscheduler.xml           # Pool fast (weight=100, minShare=1), ingest_silver (2, 0), maint (FIFO, 1, 0)
    │   ├── v4_contract.yaml            # Chuỗi quy tắc LogAppendTime, [-24h, +5s], Q2 DLQ duy nhất, Debouncing k_on=3/k_off=6
    │   ├── agronomic_bentre_travinh.yaml # Ngưỡng mặn FAO-29 / TCVN 6773:2000 & lịch sinh trưởng lúa ven biển
    │   ├── stations_500.yaml           # Danh mục 500 trạm Bến Tre – Trà Vinh (tọa độ, pha triều)
    │   └── schemas/
    │       ├── telemetry.v4.json       # EC_w, VWC, rain_flag, event_uuid (no payload hash), raw_event_time
    │       └── dlq_record.v4.json      # Đồng nhất kiểu station_id/cell_id với telemetry.v4.json
    ├── sql/
    │   ├── 01_init_schema.sql          # realtime_decisions (PARTITION BY RANGE raw_event_time + >=3 ngày), station_current_status, view valve_command
    │   └── 02_partition_maint.sql      # Thủ tục tạo phân vùng trước D+1..D+3 & DETACH PARTITION ... CONCURRENTLY
    ├── grafana/
    │   ├── provisioning/datasources/   # Auto-connect PostgreSQL 16
    │   ├── provisioning/dashboards/
    │   └── dashboards/v4_irrigation_salinity.json
    ├── src/
    │   ├── simulator/
    │   │   ├── tidal_salinity_model.py # Sóng mặn bán nhật triều (~12.42h) + rain_flag
    │   │   └── kafka_telemetry_sim.py  # 50 msg/s steady, burst 60k–360k, injector trễ 10–90s, gap 96h, lỗi schema
    │   ├── streaming/                  # 1 PySpark App duy nhất
    │   │   ├── app.py                  # Khởi tạo SparkSession (RocksDB, FairScheduler) + 3 queries + maint thread
    │   │   ├── contract_validator.py   # Parse, validate schema & kẹp biên [-24h, +5s]
    │   │   ├── q1_fast_path.py         # applyInPandasWithState (72h circular array, k_on=3/k_off=6, pre-dedup psycopg2 sink)
    │   │   ├── q2_bronze_dlq.py        # Delta Bronze + ĐẦU MỐI DUY NHẤT ghi DLQ
    │   │   ├── q3_silver.py            # Delta Silver + dropDuplicatesWithinWatermark
    │   │   └── maint_worker.py         # spark.newSession() -> OPTIMIZE / VACUUM / PG partition maint lệch pha
    │   └── ml_batch/
    │       ├── era5_bentre_travinh.py  # Refactored crawler & preprocessor (2019–2024)
    │       ├── fao56_et0.py            # Tái sử dụng trực tiếp từ src/features/build_features.py
    │       ├── train_walkforward.py    # Thuần scikit-learn: walk-forward 2019–2023 + locked test 2024
    │       └── export_forecast_json.py # Ghi nguyên tử forecasts/date=YYYY-MM-DD.json (UTC+7) qua .tmp + os.replace()
    ├── scripts/
    │   ├── download_jars.sh            # Tải đủ 6 JAR vào v4/opt/jars/
    │   ├── preflight_check.sh          # Kiểm tra RAM WSL2, disk, port 3000/5433, Docker integration
    │   └── reset_poc_volumes.sh        # Dọn volume Delta/Kafka/PG giữa các tuần để giữ đĩa < 5.5 GB
    └── tests/poc/
        ├── test_p1_ram_oom_maint.py
        ├── test_p2_burst_lag.py
        ├── test_p3_sigkill_idempotency.py
        ├── test_p4_latency_late_72h.py
        ├── test_p5_ml_walkforward_utc7.py
        ├── test_p6_delta_pg_maint.py
        └── test_p7_failsafe_grafana.py
```

---

## 3. Lộ trình Triển khai 4 Tuần & Ánh xạ 7 Bài Test PoC (P1–P7)

> **Chính sách Bảo vệ Đĩa (`< 5.5 GB`) xuyên suốt 4 tuần**: Mỗi phiên benchmark `50 msg/s` chạy tối đa `15–60 phút` (`~55 MB/giờ` trên PG16, `~54 MB/giờ` thô trên Kafka/Delta) và chạy `v4/scripts/reset_poc_volumes.sh` khi kết thúc tuần để không bị `VACUUM RETAIN 168 HOURS` khuếch đại vượt trần `5.5 GB`.

### Tuần 1 (Sprint 1): Hạ tầng Lean Edition, Data Contract V4 & Kiểm chứng RAM/OOM (`P1`)
- **Mục tiêu**: Dựng thành công cụm Docker 100% cô lập khỏi Python `3.14.4` trên Host, thông luồng end-to-end ở mức skeleton và chứng minh không OOM khi bật luồng `maint`.
- **Hạng mục triển khai**:
  1. Viết `v4/scripts/download_jars.sh` tải đủ 6 JAR (`delta-spark_2.12-3.2.1`, `delta-storage-3.2.1`, `spark-sql-kafka-0-10_2.12-3.5.3`, `spark-token-provider-kafka-0-10_2.12-3.5.3`, `kafka-clients-3.4.1`, `commons-pool2-2.11.1`) và build `v4/Dockerfile.spark`.
  2. Dựng `v4/docker-compose.yml` với giới hạn RAM & logging từ Phase 3 (`KAFKA_LOG_SEGMENT_BYTES=33554432`, `SPARK_DAEMON_MEMORY=128m`, `driver=1408m`, `worker=1472m × 2`, `postgres=448m` port `5433:5432`, `grafana=256m` port `3000:3000`, `json-file 10m × 2`).
  3. Hoàn thiện `v4/configs/schemas/telemetry.v4.json`, `dlq_record.v4.json`, `fairscheduler.xml` và `v4/sql/01_init_schema.sql` (tạo sẵn phân vùng `D-1..D+3` + `DEFAULT`).
  4. Dựng khung 1 PySpark App (`Q1`/`Q2`/`Q3` skeleton + `maint_worker.py` chạy qua `spark.newSession()`) và Simulator cơ bản phát 50 msg/s vào Kafka.
- **Ánh xạ PoC `P1` (RAM/OOM + luồng `maint` với `newSession()`)**:
  - Chạy `v4/tests/poc/test_p1_ram_oom_maint.py`: bơm tải liên tục 50 msg/s trong 30 phút đồng thời kích hoạt luồng `maint` (`spark.newSession()`) mỗi 5 phút.
  - **Tiêu chí Pass**: `0` container bị `OOMKilled` (`docker inspect` `OOMKilled=false`); tổng RSS containers ≤ ngân sách `.wslconfig` (`6.5 GB`); `maint` chạy hoàn tất không đóng băng Driver/Queries; kích thước Kafka segment roll đúng ngưỡng `32 MB`.

### Tuần 2 (Sprint 2): Lõi Streaming Dual-Path, State Machine 72h & Backpressure/Replay/Độ trễ (`P2`, `P3`, `P4`)
- **Mục tiêu**: Hoàn thiện toàn bộ nghiệp vụ xử lý mặn bán nhật triều trong `Q1`/`Q2`/`Q3` và vượt qua 3 bài test khó nhất về thông lượng, phục hồi sự cố và độ trễ.
- **Hạng mục triển khai**:
  1. Nâng cấp Simulator: mô hình `EC_w` bán nhật triều (~12.42h), `rain_flag`, burst `60k–360k` tin, injector trễ `10–90s`, bản tin quá biên `[-24h, +5s]` / sai schema, và ngắt tín hiệu 4 ngày (`96h`).
  2. Hoàn thiện **Q2** (Bronze Delta + **đầu mối duy nhất** ghi DLQ; kiểm tra `.persist()` + `.coalesce(1)` vs `.coalesce(2)` khi xả backlog) và **Q3** (Silver Delta + `dropDuplicatesWithinWatermark` 2 phút trên `RocksDBStateStoreProvider`, hỗ trợ cấu hình `maxBytesPerTrigger` `8m`/`16m`).
  3. Hoàn thiện **Q1** (`applyInPandasWithState`, không watermark `GroupStateTimeout.NoTimeout`): sort `(raw_event_time, kafka_offset)`, Debouncing (`k_on=3`, `k_off=6`), Hysteresis, mảng vòng 72 ô giờ (dọn `last_hour+1 .. min(curr_hour, last_hour+72)` **trước** khi cộng `min(dt, 60s)`), luật rửa mặn FAO-29 / TCVN 6773:2000, `foreachBatch` pre-dedup `station_current_status` + `INSERT ... ON CONFLICT (event_uuid, raw_event_time) DO NOTHING` cho `realtime_decisions`.
- **Ánh xạ PoC `P2`, `P3`, `P4`**:
  - **`P2` (Xả backlog 360k tin & tốc độ tụt lag Q1/Q2/Q3)**: Nạp 360k bản tin backlog (tương đương 2h ở 50 msg/s), đo tốc độ tụt consumer lag của Q1/Q2/Q3 với `.coalesce(1)` + `maxBytesPerTrigger=16m` và đối chứng với `8m` chống Head-of-Line Blocking. **Pass**: toàn bộ 360k tin được xả sạch, lag về `0`, không `OOMKilled`, không lỗi `CardinalityViolation` trên PostgreSQL.
  - **`P3` (Replay & Lũy đẳng State Store + PostgreSQL khi `SIGKILL`)**: Giữa lúc đang chạy 50 msg/s, bắn `docker kill -s SIGKILL` vào `spark-driver` và `docker stop spark-worker-2`, sau đó khởi động lại. **Pass**: State Store phục hồi từ checkpoint trên Shared Volume, `realtime_decisions` có `0` bản ghi trùng `(event_uuid, raw_event_time)`, `station_current_status` phản ánh đúng bản tin mới nhất.
  - **`P4` (Độ trễ $p_{95} < 5\text{s}$, trễ 10–90s & mất tín hiệu 4 ngày)**: Đo phân phối độ trễ từ `LogAppendTime` tới commit PostgreSQL ở tải 50 msg/s; tiêm bản tin trễ `10–90s` xen kẽ luồng chuẩn; tiêm khoảng nghỉ 4 ngày (`96h`). **Pass**: $p_{95} < 5.0\text{s}$; bản tin trễ bị bỏ qua cập nhật state (**không reset oan bộ đếm mở khóa `k_off=6`**); sau khoảng nghỉ 4 ngày, mảng vòng 72 ô giờ sạch hoàn toàn giá trị cũ trước khi tích lũy giờ mới.

### Tuần 3 (Sprint 3): Batch ML `scikit-learn` (Bến Tre – Trà Vinh) & Bảo trì Song song (`P5`, `P6`)
- **Mục tiêu**: Khép kín vòng phản hồi Batch ML -> Streaming và chứng minh bảo trì Delta + PostgreSQL chạy song song mà không làm trượt SLA của luồng Q1.
- **Hạng mục triển khai**:
  1. Xây `v4/Dockerfile.ml` và refactor pipeline ERA5-Land (`2019–2024`, Bến Tre – Trà Vinh), tái sử dụng trực tiếp `fao56_et0.py` & `metrics.py`.
  2. Xây `train_walkforward.py` (thuần `scikit-learn`: `Ridge`, `RandomForestRegressor`, `Persistence`) với kiểm định **walk-forward `2019–2023`** và tập test khóa cứng **`2024`**; xuất `forecasts/date=YYYY-MM-DD.json` theo múi giờ **UTC+7** bằng ghi tạm `.tmp` + `os.replace()`.
  3. Nối Q1 đọc `forecasts/date=YYYY-MM-DD.json` trên Shared Volume (tuyệt đối không cache âm `UNKNOWN`).
  4. Hoàn thiện `maint_worker.py` (`spark.newSession()`, `shuffle.partitions=32`, chạy lệch pha): Delta `OPTIMIZE` / `VACUUM` (`RETAIN 168 HOURS`), kịch bản `RESTORE`, và tạo/gỡ phân vùng PostgreSQL bằng `DETACH PARTITION ... CONCURRENTLY` (`lock_timeout='2000ms'`, giữ ≥ 3 ngày phân vùng).
- **Ánh xạ PoC `P5`, `P6`**:
  - **`P5` (ML Baseline walk-forward 2019–2023, test 2024 & đổi ngày UTC+7)**: Chạy training + đánh giá JSON metrics trên tập `2024`; mô phỏng chuyển ngày `23:59:55+07` -> `00:00:05+07` khi file dự báo ngày mới xuất hiện trễ `30s`. **Pass**: Có đầy đủ kết quả walk-forward `2019–2023` và test `2024`; Q1 không ném `JSONDecodeError`, giữ an toàn `UNKNOWN` trong `30s` đầu và tự động nạp dự báo mới ngay khi `os.replace()` hoàn tất (không bị kẹt cache âm).
  - **`P6` (Delta `OPTIMIZE`/`RESTORE` & PG `DETACH CONCURRENTLY` song song Q1)**: Kích hoạt `maint` chạy `OPTIMIZE` Delta + `DETACH PARTITION ... CONCURRENTLY` trong lúc Q1 đang xử lý 50 msg/s. **Pass**: không có khóa `ACCESS EXCLUSIVE` chặn `INSERT` của Q1, độ trễ $p_{95}$ của Q1 vẫn duy trì **`< 5.0s`**, và lệnh `RESTORE TABLE ... TO VERSION AS OF` phục hồi nguyên vẹn snapshot Delta trước đó.

### Tuần 4 (Sprint 4): Serving Fail-safe View, Grafana Dashboard & Tổng duyệt Demo (`P7`)
- **Mục tiêu**: Hoàn thiện tầng quan sát Grafana, kiểm chứng cơ chế an toàn van `> 60s -> OFF`, chốt toàn bộ số liệu và dọn sạch không gian đĩa dưới `< 5.5 GB`.
- **Hạng mục triển khai**:
  1. Cấu hình Grafana provisioning (`datasources` PostgreSQL 16 + dashboard `v4_irrigation_salinity.json`): hiển thị `EC_w`, proxy `EC_e` 72h, độ ẩm đất `VWC`, lệnh van `effective_command` vs `raw_command`, biểu đồ lỗi DLQ từ Q2 và độ trễ Q1.
  2. Hoàn thiện script chạy demo End-to-End 8–10 phút (`v4/scripts/run_demo_e2e.sh`) và tổng kiểm tra lại toàn bộ P1–P7 trên phiên bản đóng băng.
- **Ánh xạ PoC `P7` (Fail-safe view `valve_command > 60s -> OFF` & Grafana)**:
  - Chạy `v4/tests/poc/test_p7_failsafe_grafana.py`: cho 500 trạm hoạt động bình thường, sau đó ngắt tín hiệu 50 trạm mẫu (`ON` trước đó) trong `65 giây`; đồng thời kiểm chứng trường hợp bản tin hợp lệ đến trễ `65s`.
  - **Pass**: Ngay sau mốc `60s` (`now() - last_event_time > INTERVAL '60 seconds'` trên cột `TIMESTAMPTZ` UTC), view `valve_command` trả **`effective_command = 'OFF'`** và **`is_failsafe_expired = true`** cho 100% trạm mất tín hiệu; Grafana cập nhật trạng thái cảnh báo trong chu kỳ refresh và tổng đĩa dự án cuối kỳ giữ `< 5.5 GB`.

### 3.1. Ma trận Tổng hợp 7 Bài Test PoC (P1–P7)

| Mã PoC | Tuần | Trọng tâm kiểm thử | Kiểm soát rủi ro Phase 3 áp dụng | Tiêu chí Nghiệm thu Định lượng (Pass Gate) |
| --- | :---: | --- | --- | --- |
| **P1** | 1 | RAM/OOM + luồng `maint` (`newSession()`) | `SPARK_DAEMON_MEMORY=128m`, `driver=640m`, `exec=512m`, `RocksDB`, `KAFKA_LOG_SEGMENT_BYTES=32MB` | `0` `OOMKilled`; tổng RAM container vừa `.wslconfig` `6.5 GB`; segment Kafka = `32 MB` |
| **P2** | 2 | Xả backlog 360k tin & tụt lag Q1/Q2/Q3 | `.coalesce(1)` vs `(2)`, `maxBytesPerTrigger=16m` vs `8m`, pre-dedup `station_current_status` | Lag Q1/Q2/Q3 về `0` sau burst `360k`; `0` `CardinalityViolation`; `0` `OOMKilled` |
| **P3** | 2 | Replay & Lũy đẳng State Store + PG khi `SIGKILL` | Checkpoint trên Shared Volume, `ON CONFLICT (event_uuid, raw_event_time) DO NOTHING` | Phục hồi tự động sau `SIGKILL`; `0` bản ghi trùng trong `realtime_decisions` |
| **P4** | 2 | Độ trễ $p_{95} < 5\text{s}$, trễ 10–90s & gap 4 ngày (72h) | `fairscheduler.xml` (`fast=100`), `Q1 Trigger=1.5s`, No Watermark, sort `(raw_event_time, offset)` | $p_{95} < 5.0\text{s}$ @ 50 msg/s; trễ 10–90s **không reset `k_off`**; gap 96h xóa sạch mảng 72h |
| **P5** | 3 | ML `scikit-learn` walk-forward `2019–2023`, test `2024`, đổi ngày UTC+7 | `os.replace()` nguyên tử, **không negative caching `UNKNOWN`**, cô lập `Dockerfile.ml` | Báo cáo metrics `2024` đầy đủ; đổi ngày `UTC+7` không `JSONDecodeError`, không kẹt `UNKNOWN` |
| **P6** | 3 | Delta `OPTIMIZE`/`RESTORE` & PG partition song song | `maint` chạy lệch pha `shuffle.partitions=32`, `DETACH PARTITION CONCURRENTLY`, giữ ≥ 3 ngày | `0` `ACCESS EXCLUSIVE` block Q1; Q1 $p_{95} < 5.0\text{s}$ khi `maint` chạy; `RESTORE` thành công |
| **P7** | 4 | Fail-safe view `valve_command > 60s -> OFF` & Grafana | Thống nhất `TIMESTAMPTZ` (UTC), Grafana `3000:3000`, PG `5433:5432` | 100% trạm mất tín hiệu > 60s tự chuyển `effective_command = 'OFF'` trên SQL & Grafana |

---

## 4. Prompt Khởi tạo Triển khai (Implementation Kickoff Prompt — Tuần 1 / P1)

Sử dụng prompt dưới đây **sau khi đã hoàn tất 100% Pre-flight Checklist (Mục 1.3)** và đang đứng trên nhánh `feat/v4-lean-lakehouse`:

```text
Tôi đã hoàn tất Pre-flight Checklist (ổ C: >= 35 GB trống, .wslconfig memory=6656MB + sparseVhd=true, Docker WSL2 Integration đang bật, đã dừng DB Windows xung đột cổng 5432, và đang ở nhánh `feat/v4-lean-lakehouse`).

Hãy thực hiện Bước 1 của Tuần 1 (dựng hạ tầng Docker V4.0 Lean Edition & kịch bản test P1) với các ràng buộc nghiêm ngặt sau:
1. Chỉ tạo tệp mới bên trong thư mục `v4/`. Tuyệt đối KHÔNG sửa đổi bất kỳ tệp nào của phiên bản cũ V1–V3 (`src/`, `configs/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`, `tests/`).
2. Tạo `v4/scripts/download_jars.sh` tải đúng 6 JAR offline vào `v4/opt/jars/` cho Spark 3.5.3 / Scala 2.12 / Delta 3.2.1 (`delta-spark_2.12-3.2.1.jar`, `delta-storage-3.2.1.jar`, `spark-sql-kafka-0-10_2.12-3.5.3.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.3.jar`, `kafka-clients-3.4.1.jar`, `commons-pool2-2.11.1.jar`).
3. Tạo `v4/requirements-streaming.txt` và `v4/Dockerfile.spark` từ `apache/spark:3.5.3-python3`, ghim `pyspark==3.5.3`, `delta-spark==3.2.1`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `confluent-kafka==2.5.3`, copy `/opt/jars/*.jar` và khóa `PYSPARK_PYTHON=/usr/bin/python3`.
4. Tạo `v4/configs/fairscheduler.xml` (`fast` weight=100 minShare=1; `ingest_silver` weight=2 minShare=0; `maint` FIFO weight=1 minShare=0) và `v4/sql/01_init_schema.sql` (bảng phân vùng `realtime_decisions` tạo sẵn 4 ngày phân vùng, `station_current_status`, view `valve_command` fail-safe > 60s -> 'OFF' chuẩn TIMESTAMPTZ).
5. Tạo `v4/docker-compose.yml` gồm Kafka (KRaft 4 partitions, `KAFKA_LOG_SEGMENT_BYTES=33554432`, retention 2h / 128MB), Spark Master (`320m`) + Spark Driver (`1408m`, `-Xmx640m`) + 2 Spark Workers (`1472m` mỗi Worker, `SPARK_DAEMON_MEMORY=128m`, `-Xmx512m`, `memoryOverhead=384m`, `RocksDBStateStoreProvider`), PostgreSQL 16 (`448m`, port `5433:5432`), Grafana 11 (`256m`, port `3000:3000`), và áp dụng logging `json-file` (`max-size: 10m`, `max-file: 2`) cho 100% service.
6. Tạo khung 1 Spark App (`v4/src/streaming/app.py`) chạy 3 query skeleton (`Q1` trigger `1.5s`, `Q2` bronze/dlq, `Q3` silver) + luồng `maint` dùng `spark.newSession()`, cùng simulator tối thiểu 50 msg/s và script kiểm chứng PoC `P1` (`v4/tests/poc/test_p1_ram_oom_maint.py`).
7. Chạy `download_jars.sh`, `docker compose -f v4/docker-compose.yml up -d --build`, chạy bài test P1 và báo cáo lại `docker stats --no-stream`, kiểm tra `OOMKilled=false` và dung lượng đĩa tiêu thụ thực tế.
```
