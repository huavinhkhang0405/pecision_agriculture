# Phiếu Nhiệm vụ Sprint 2 — TV2 (`@Ngocc508`): State Machine, Q1/Q2/Q3 & Unit Tests

- **Người nhận việc**: TV2 (`@Ngocc508`)
- **Mục tiêu Sprint 2**: Hoàn thiện toàn bộ luồng xử lý trạng thái `applyInPandasWithState` trong Q1, hoàn thiện Q2 (Bronze + đầu mối DLQ duy nhất) & Q3 (Silver + watermark/dedup), và phủ 100% unit test cho mọi ca biên từ `test_matrix_p4.md` của TV4 để sẵn sàng chạy **PoC P2, P3, P4**.
- **Nhánh làm việc**: `feat/s2-tv2-state-machine` (tách từ `feat/v4-lean-lakehouse`).

---

## 0. Checklist chuyển giao mượt mà từ Sprint 1 → Sprint 2 (BẮT BUỘC LÀM TRƯỚC)

Thực hiện đúng theo thứ tự 3 bước dưới đây trước khi viết bất kỳ dòng code Sprint 2 nào:

1. **Dọn nhánh Sprint 1 & đồng bộ mốc mới nhất (`399c803` / sau tag `s1-poc-p1-verified`):**
   - Kiểm tra trạng thái thư mục làm việc:
     ```bash
     git status
     ```
     *(Nếu còn file rác/thử nghiệm từ Sprint 1, hãy `git stash` hoặc xóa sạch để working tree trống hoàn toàn.)*
   - Đồng bộ `feat/v4-lean-lakehouse` với `origin`:
     ```bash
     git fetch origin --prune && git checkout feat/v4-lean-lakehouse && git pull --ff-only origin feat/v4-lean-lakehouse
     ```
   - Xóa nhánh Sprint 1 cũ đã merge (ví dụ `feat/s1-tv2-contract-streaming`) để tránh commit nhầm code Sprint 2 vào nhánh cũ:
     ```bash
     git branch -d feat/s1-tv2-contract-streaming
     ```
   - Tách nhánh mới cho Sprint 2:
     ```bash
     git checkout -b feat/s2-tv2-state-machine
     ```

2. **Chạy kiểm tra baseline trước khi sửa code:**
   ```bash
   pytest -q v4/tests/ --ignore=v4/tests/poc
   ```
   *(Phải **PASS 100%** trên Python 3.11 trước khi bắt đầu sửa bất kỳ tệp nào.)*

3. **BẮT BUỘC đọc các bản vá Gate 1C của TV1 (`3503b5d` & `9547256`) để tuyệt đối KHÔNG làm hồi quy (regress):**
   - **`v4/src/streaming/app.py`**: TV1 gọi 4 hook qua `_load_optional_hook` với chữ ký cố định — **phải giữ nguyên 100% chữ ký gọi từ `app.py`**:
     - `streaming.q1_fast_path.start_q1_fast_path(spark, config)`
     - `streaming.q2_bronze_dlq.start_q2_bronze_dlq(spark, config)`
     - `streaming.q3_silver.start_q3_silver(spark, config)`
     - `streaming.maint_worker.run_maint_cycle(maint_spark, config)` *(trong đó `maint_spark = spark.newSession()`)*
   - **`v4/src/streaming/q2_bronze_dlq.py`**: Bản vá Gate 1C (`3503b5d`) đã bổ sung `_get_bronze_schema()` (schema **11 cột** gồm `event_uuid`, `station_id`, `cell_id`, `raw_event_time`, `log_append_time`, `ec_w`, `vwc`, `rain_flag`, `source_partition`, `source_offset`, `raw_payload`) và hàm `ensure_bronze_delta_table(spark, bronze_path)` được gọi ngay trong `start_q2_bronze_dlq` để khởi tạo Delta Bronze rỗng đúng schema trước khi `Q3` đọc. **Tuyệt đối không xóa hoặc đổi schema 11 cột này.**
   - **`v4/src/streaming/q3_silver.py`**: Bản vá Gate 1C (`3503b5d`) import và gọi `ensure_bronze_delta_table(spark, bronze_path)` trước `spark.readStream.format("delta").option("maxBytesPerTrigger", max_bytes_per_trigger).load(bronze_path)`. **Phải giữ nguyên cơ chế khởi tạo an toàn này.**
   - **`v4/src/streaming/maint_worker.py`**: Bản vá Gate 1C (`9547256`) đã giới hạn fan-out cho `VACUUM` trên `maint_spark = spark.newSession()`:
     - `spark.sql.shuffle.partitions = "32"`
     - `spark.sql.sources.parallelPartitionDiscovery.parallelism = "8"`
     - `spark.databricks.delta.vacuum.parallelDelete.enabled = "false"`
     **Tuyệt đối không ghi đè, không bỏ các config giới hạn VACUUM này và không chuyển sang dùng session chính của streaming.**

---

## 1. Phạm vi CODEOWNERS (Được phép vs. Cấm sửa)

- **Được phép sửa**:
  - `v4/configs/schemas/telemetry.v4.json`, `v4/configs/schemas/dlq_record.v4.json` *(chỉ khi có sự đồng thuận hợp đồng; tránh phá tương thích ngược)*
  - `v4/configs/v4_contract.yaml`, `v4/configs/agronomic_angiang_dongthap.yaml`
  - `v4/src/streaming/contract_validator.py`
  - `v4/src/streaming/state_machine_core.py`
  - `v4/src/streaming/q1_fast_path.py`
  - `v4/src/streaming/q2_bronze_dlq.py`
  - `v4/src/streaming/q3_silver.py`
  - `v4/src/streaming/maint_worker.py`
  - `v4/tests/unit/*` *(các unit test thuộc phần streaming / state machine / validator)*
- **Cấm sửa**:
  - `v4/src/streaming/app.py`, `.github/*`, `v4/docker-compose.yml`, `v4/sql/*`, `v4/tests/poc/*` (TV1).
  - `v4/src/simulator/*`, `v4/src/ml_batch/*`, `v4/configs/stations_500.yaml` (TV3).
  - `v4/docs/*` (TV1 & TV5) và toàn bộ mã nguồn ngoài `v4/`.

---

## 2. Đặc tả I-O-V (Input – Output – Verification)

### 2.1. INPUT
1. **Mã nguồn & bản vá Gate 1C** trong `v4/src/streaming/` (`app.py`, `state_machine_core.py`, `contract_validator.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`).
2. **Hợp đồng & ngưỡng nông học**:
   - `v4/configs/v4_contract.yaml`: `k_on=3`, `k_off=6`, `ec_window_hours=72`, `max_dt_seconds_per_event=60`, `failsafe_timeout_seconds=60`, `bounds_hours_past=24`, `bounds_seconds_future=5`, `tie_break_order=[raw_event_time, kafka_partition, kafka_offset]`.
   - `v4/configs/agronomic_angiang_dongthap.yaml`: `pwp=0.18`, `mad=0.28`, `fc=0.38`, `saturation=0.52`, `ec_w_safe_max=1.5`, `ec_w_warning=2.0`, `ec_w_lockout=3.0`, `ec_e_72h_lockout=3.0`, `target_vwc_max=0.50`.
3. **Ma trận ca kiểm thử từ TV4**: `v4/docs/sprint2/test_matrix_p4.md` (nhận sớm sau Gate 2A) và `test_plan_p2_p3_dlq.md` (các ca biên DLQ / P2 / P3).

### 2.2. OUTPUT bắt buộc
1. **Hoàn thiện `applyInPandasWithState` trong `q1_fast_path.py` & `state_machine_core.py`**:
   - **Không** đặt `.withWatermark(...)` trên luồng đọc Kafka của Q1; giữ `GroupStateTimeout.NoTimeout`.
   - Giữ `state_machine_core.py` **thuần Python** (không import `pyspark`).
   - Đảm bảo **mảng vòng 72 giờ** (`ring_ec_sec`, `ring_dt_sec` 72 ô): dọn các ô `last_hour + 1 .. min(curr_hour, last_hour + 72)` **trước** khi cộng `min(dt_seconds, 60.0)`, xử lý sạch tình huống **mất tín hiệu 96 giờ** (96h gap xóa toàn bộ 72 ô cũ, `ec_e_72h` tính lại từ dữ liệu mới).
   - **Debouncing & Hysteresis**: kiểm chứng đầy đủ `k_on=3` (`vwc < 0.28`), `k_off=6` (`vwc >= 0.38` hoặc `vwc >= 0.52` hoặc mưa an toàn), giữ trạng thái trong vùng trễ `[0.28, 0.38)`, khóa tưới ngay lập tức khi `EC_w >= 3.0` hoặc `ec_e_72h >= 3.0` (`SALINITY_LOCKOUT`), và luật rửa mặn khi `rain_flag=true` + `EC_w <= 1.5` + `ec_e_72h > 1.5` + `VWC < 0.50`.
   - **Bản tin trễ 10–90s & tie-break**: bản tin đến trễ `(curr_epoch, kafka_partition, kafka_offset) <= (last_event_time_epoch, last_partition, last_kafka_offset)` phải trả `ignored_late=True` (`IGNORED_LATE_EVENT`), **tuyệt đối không** làm reset oan bộ đếm `k_on_count` / `k_off_count` và không cập nhật `station_current_status`.
   - **Chống `CardinalityViolation` & lũy đẳng PostgreSQL (P2/P3)**: trong `_write_batch_to_postgres`, `pre_dedup_station_latest` giữ đúng 1 dòng mới nhất không-trễ cho mỗi `station_id` theo `(raw_event_time, kafka_partition, kafka_offset)` trước khi `execute_values` vào `station_current_status`; `realtime_decisions` dùng `ON CONFLICT (event_uuid, event_time) DO NOTHING`. Kiểm tra an toàn khi micro-batch burst lớn (P2) hoặc chạy lại batch sau `SIGKILL` (P3).
   - Giữ cơ chế đọc dự báo UTC+7 (`load_forecast_utc7`) không cache âm khi thiếu file (`UNKNOWN`).

2. **Hoàn thiện `q2_bronze_dlq.py` (Bronze + đầu mối DLQ duy nhất)**:
   - Q2 là **nơi duy nhất** ghi DLQ (cả Delta `telemetry_dlq` lẫn Kafka topic `sensor_dlq`).
   - Giữ nguyên schema **11 cột** (`_get_bronze_schema`) và `ensure_bronze_delta_table`.
   - Giữ `.coalesce(1)` khi ghi Delta Bronze và DLQ để chống bùng nổ small files trong burst P2.
   - Đảm bảo phân loại chính xác mọi mã lỗi từ `contract_validator.py`: `MALFORMED_JSON`, `MISSING_REQUIRED_FIELDS`, `SCHEMA_VALIDATION_FAILED`, `INVALID_EVENT_UUID`, `UNKNOWN_CELL_ID`, `OUT_OF_BOUNDS_TIMESTAMP` (bao gồm biên `[-24h, +5s]` so với `LogAppendTime`).

3. **Hoàn thiện `q3_silver.py` (Silver + `maxBytesPerTrigger` + khử trùng)**:
   - Giữ `ensure_bronze_delta_table(spark, bronze_path)` và `.option("maxBytesPerTrigger", max_bytes_per_trigger)` (mặc định `"8m"` từ `AppConfig`) để không bùng RAM khi drain burst 60k–100k+ dòng từ Bronze.
   - Bổ sung/kiểm chứng **dedup với watermark hoặc Delta MERGE lũy đẳng** theo `event_uuid` (đảm bảo khi Q3 đọc lại micro-batch sau `SIGKILL` ở PoC P3 hoặc khi có bản ghi trùng, bảng Silver `telemetry_clean` không bị trùng `event_uuid` và không phát sinh quá nhiều file nhỏ nhờ `.coalesce(1)`).

4. **Unit tests trong `v4/tests/unit/`**:
   - Bao phủ **100% các ca biên định lượng** trong `v4/docs/sprint2/test_matrix_p4.md` (tối thiểu 12 ca: `k_on=3`/`k_off=6`, vùng trễ Hysteresis, trễ 10–90s không reset bộ đếm, vòng 72h & nghỉ 96h, `SALINITY_LOCKOUT`, rửa mặn `RAIN_LEACHING_ON`).
   - Bổ sung test cho đường viết Q1 (`pre_dedup_station_latest`, idempotency, batch rỗng/toàn bản ghi trễ), Q2 validation routing / DLQ record, Q3 dedup logic (mock hoặc pure-Python helper test không cần Spark cluster).

### 2.3. VERIFICATION (Cổng nghiệm thu Gate 2B cho TV2)
Trước khi mở PR từ `feat/s2-tv2-state-machine` vào `feat/v4-lean-lakehouse`, TV2 phải tự chạy và đạt xanh 100%:
1. `ruff check --select E9,F63,F7,F82 v4/src v4/tests` → exit code `0`.
2. `pytest -q v4/tests/ --ignore=v4/tests/poc` → **100% PASS, 0 skipped**.
3. Kiểm tra `git diff --name-only origin/feat/v4-lean-lakehouse...HEAD` → **chỉ** chứa các tệp thuộc quyền CODEOWNERS của `@Ngocc508`.
4. Kiểm tra thủ công các bản vá Gate 1C (`_get_bronze_schema` 11 cột, `ensure_bronze_delta_table`, `maint_spark` VACUUM cap, 4 hook `app.py`) còn nguyên vẹn.
5. Gửi PR lên `feat/v4-lean-lakehouse`, đợi CI `.github/workflows/v4-ci.yml` xanh 2 job, rồi báo TV1 (`@huavinhkhang0405`) review logic và approve.
