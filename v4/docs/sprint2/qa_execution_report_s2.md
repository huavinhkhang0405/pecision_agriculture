# Báo cáo Kết quả Thực thi QA — Sprint 2 (Gate 2C)

Tài liệu đối chiếu toàn bộ ma trận ca kiểm thử trong [test_matrix_p4.md](file:///home/rockyhua/projects/pecision_agriculture/v4/docs/sprint2/test_matrix_p4.md) và kế hoạch kiểm thử trong [test_plan_p2_p3_dlq.md](file:///home/rockyhua/projects/pecision_agriculture/v4/docs/sprint2/test_plan_p2_p3_dlq.md) với kết quả thực thi thực tế ở Gate 2C (trên nhánh `feat/v4-lean-lakehouse`, commit `5500bad`).

---

## 1. Tổng quan kết quả thực thi QA Sprint 2

- **Mốc mã nguồn nghiệm thu:** Nhánh `feat/v4-lean-lakehouse`, Commit `5500bad` (sau khi hợp nhất PR #24 `8293e96` và PR #25 `5500bad`).
- **Bộ Unit Tests (`PYTHONPATH=. pytest -q v4/tests/ --ignore=v4/tests/poc`):** **`43/43 PASS`** (tỷ lệ đạt `100%`, exit code `0`):
  - `test_contract_validator.py`: `5/5 PASS`
  - `test_fao56_metrics.py`: `5/5 PASS`
  - `test_maint_worker.py`: `1/1 PASS`
  - `test_ml_walk_forward.py`: `4/4 PASS`
  - `test_q1_fast_path.py`: `2/2 PASS`
  - `test_q2_q3_pipeline.py`: `3/3 PASS`
  - `test_simulator_dryrun.py`: `8/8 PASS`
  - `test_state_machine_core.py`: `15/15 PASS`
- **Bộ Host PoC Suites (`v4/tests/poc/`):** **`100% PASS`** trên cụm Docker Compose V4.0 Lean Edition (`7/7` container `OOMKilled=false`):
  - `test_p2_burst_lag.py` (`poc_p2_1797559243`): **PASS** (`60,850` msgs, xả lag `10,150 -> 100 -> 0` trong `49.685s < 300s`).
  - `test_p3_sigkill_idempotency.py` (`poc_p3_1797561351`): **PASS** (`SIGKILL v4-spark-worker-1`, `100/100` UUID duy nhất, `0` trùng/mất, `1000/1000s` & `980/980s`).
  - `test_p4_latency_late_72h.py` Parts A–E (`poc_p4_a_1797571053`..`poc_p4_e_1797571155`): **5/5 PASS** (`p95 = 1,880.66 ms` trên suite JSON / `2,937.36 ms` trên pytest `< 5,000 ms`).
- **Trạng thái lỗi phát sinh trong Gate 2C:** Ghi nhận **`1` Blocker P0** (`BUG-S2-01` — độ trễ Part A vượt ngưỡng trước khi tối ưu) đã được xử lý triệt để và đóng (**`RESOLVED / CLOSED`**); **`0` lỗi mở**.

---

## 2. Bảng đối chiếu chi tiết theo `test_matrix_p4.md` (4 nhóm ca biên P4)

| Nhóm ca biên | Mã ca (`Case_ID`) | Yêu cầu kiểm thử cốt lõi | Bằng chứng Unit Test (`v4/tests/unit/`) | Bằng chứng Host PoC (`test_p4_latency_late_72h.py`) | Kết quả |
| :--- | :--- | :--- | :--- | :--- | :---: |
| **Nhóm A — Debounce, Hysteresis, Salinity Lockout & Rain Leaching** | `P4-01a`, `P4-01b`, `P4-01c` | Khởi tạo state `total_dt=0`; debounce `k_on=3` mẫu khô (`VWC < 0.28`) bật van `ON` (`DEBOUNCE_ON`) | `test_debouncing_k_on_3_and_k_off_6` (`test_state_machine_core.py`) | Thực thi luồng `STN_491` & `STN_499` (`test_p4_part_b`, `test_p3_sigkill`) xác nhận pha debounce bật `ON` | **PASS** |
| **Nhóm A — Hysteresis** | `P4-02` | VWC trong vùng trễ `[0.28, 0.38)` giữ nguyên trạng thái `ON` (`HOLD_ON`), không dao động tắt sớm | `test_hysteresis_band_holds_state_without_oscillation` (`test_state_machine_core.py`) | Vận hành liên tục trên state machine thuần Python được Q1 gọi trực tiếp (`_stateful_station_eval`) | **PASS** |
| **Nhóm A — Debounce OFF** | `P4-03a`..`P4-03f` | Debounce `k_off=6` mẫu ẩm (`VWC >= 0.38`) mới tắt van `OFF` (`DEBOUNCE_OFF`) và reset `k_off=0` | `test_debouncing_k_on_3_and_k_off_6`, `test_saturation_debounce_turns_off_after_k_off` (`test_state_machine_core.py`) | Part B (`poc_p4_b_1797571089`, `STN_491`): mẫu ẩm thứ 6 chuyển van `OFF`, `reason_code=DEBOUNCE_OFF` | **PASS** |
| **Nhóm A — Salinity Lockout & Rain Leaching** | `P4-04a`, `P4-04b`, `P4-04c`, `P4-13` | Khóa van `OFF` ngay lập tức (`SALINITY_LOCKOUT`) theo ngưỡng đất phù sa (`>= 3.0`) và đất phèn/sét nặng (`>= 2.5`) kể cả khi có mưa; rửa mặn (`RAIN_LEACHING_ON`) khi `rain_flag=true`, `ec_w <= 1.5`, `ec_e_72h > 1.5` | `test_salinity_lockout_forces_off`, `test_salinity_leaching_when_rain_and_elevated_ec_e_72h`, `test_ec_72h_caps_dt_at_60s_and_triggers_lockout_at_threshold` (`test_state_machine_core.py`) | `test_simulator_mode_tidal_salinity` (`test_simulator_dryrun.py`) + Part C xác nhận ngưỡng mặn & chuỗi Q1 live | **PASS** |
| **Nhóm B — Bản tin đến trễ (10–90s)** | `P4-05a..b`, `P4-06a..b`, `P4-07a..c` | Bản tin cũ đến trễ (`-10s` đến `-70s`, biên `10–90s`) so với `last_event_time` bị gắn `IGNORED_LATE_EVENT`, không cập nhật state, không reset oan `k_on`/`k_off`, không ghi đè `station_current_status` | `test_late_event_does_not_reset_k_off`, `test_late_event_does_not_reset_k_on_count`, `test_tie_break_deterministic_by_event_time_partition_and_offset`, `test_same_timestamp_ordering_uses_partition_then_partition_offset`, `test_pre_dedup_station_latest_ignores_late_rows_and_uses_partition_order` (`test_state_machine_core.py`), `test_postgres_writes_match_serving_schema_and_exclude_late_status`, `test_postgres_skips_empty_status_upsert_for_late_only_batch` (`test_q1_fast_path.py`) | Part B (`poc_p4_b_1797571089`, `STN_491`): bơm mẫu `-30s` và `-70s` trong khi `k_off=4`; cả hai gắn `IGNORED_LATE_EVENT`, giữ `valve_status=ON`, không reset `k_off` (`sixth_wet_flipped_off=true`) | **PASS** |
| **Nhóm C — Mảng vòng 72h & Nghỉ 96h** | `P4-08a..c`, `P4-09a..c`, `P4-10a..b` | Giới hạn bước `dt <= 60s/event`, trượt hết hạn slot ở giờ 73, xóa sạch toàn bộ 72 slot khi mất tín hiệu `96h` (`> 72h`) | `test_ec_72h_caps_dt_at_60s_and_triggers_lockout_at_threshold`, `test_96h_signal_loss_clears_72h_ring_buffer_before_adding_new_dt` (`test_state_machine_core.py`), `test_simulator_mode_silence_gap_96h` (`test_simulator_dryrun.py`) | Part C (`STN_RING_72H` / `STN_492`): `ec_after_initial=4.0`, `ec_after_73h=1.0`, `ec_after_96h=1.2`, `ring_dt_cleared_to_zero_on_96h_gap=true`, live Q1 `ec_e_72h=0.9291` | **PASS** |
| **Nhóm D — Fail-safe `> 60s -> OFF`** | `P4-11`, `P4-12` | SQL view `valve_command` giữ `ON` khi `<= 60s` (`is_failsafe_expired=false`) và ép `OFF` khi `> 60s` (`is_failsafe_expired=true`) | Phối hợp kiểm chứng schema serving `test_q1_fast_path.py` | Part E (`poc_p4_e_1797571155`, `STN_494`): mẫu tươi `4.44s` (`4.437253s`) → `valve_command=ON` (`expired=false`); mẫu quá hạn `63.11s` (`63.111515s`) → `valve_command=OFF` (`expired=true`) | **PASS** |

---

## 3. Bảng đối chiếu chi tiết theo `test_plan_p2_p3_dlq.md` (DLQ Contract Faults, PoC P2 & PoC P3)

> **Lưu ý tên Kafka DLQ topic thực tế trong mã nguồn V4:** `docker-compose.yml`, `src/streaming/app.py` và `src/streaming/q2_bronze_dlq.py` cấu hình mặc định Kafka DLQ topic là **`sensor_dlq`** (`KAFKA_DLQ_TOPIC=sensor_dlq`).

### 3.1. Bảng A — Data Contract & Single-Writer DLQ (`DLQ-01` đến `DLQ-08`)

| Fault ID | Loại lỗi biên / Hợp đồng | Kỳ vọng Q1 & Q2 | Bằng chứng Unit Test & Host PoC | Kết quả |
| :--- | :--- | :--- | :--- | :---: |
| `DLQ-01` | Lệch đồng hồ tương lai (`> +5s` / `ERR_CLOCK`) | Q1 bỏ qua (`0` dòng PG); Q2 ghi đúng `1` bản ghi vào Delta `telemetry_dlq` + Kafka `sensor_dlq` (`OUT_OF_BOUNDS_TIMESTAMP`) | `test_out_of_bounds_timestamps_rejected` (`test_contract_validator.py`), `test_q2_classify_routes_valid_11col_bronze_and_all_dlq_error_codes` (`test_q2_q3_pipeline.py`), Host PoC Part D (`err_clock=1`, `pg_fault_rows_count=0`) | **PASS** |
| `DLQ-02` | Bản tin quá cũ (`< -24h`) | Q1 bỏ qua; Q2 ghi vào Delta `telemetry_dlq` + Kafka `sensor_dlq` (`OUT_OF_BOUNDS_TIMESTAMP`) | `test_out_of_bounds_timestamps_rejected`, `test_q2_classify_routes_valid_11col_bronze_and_all_dlq_error_codes`, Host PoC Part D (`stale_30h=1`, `pg_fault_rows_count=0`) | **PASS** |
| `DLQ-03` | Thiếu trường bắt buộc (`MISSING_REQUIRED_FIELDS`) | Q1 bỏ qua không crash; Q2 ghi DLQ | `test_schema_and_contract_violations` (`test_contract_validator.py`), `test_q2_classify_routes_valid_11col_bronze_and_all_dlq_error_codes` | **PASS** |
| `DLQ-04` | Ngoài miền vật lý `EC_w` (`< 0.0` hoặc `> 50.0`) | Q1 bỏ qua; Q2 ghi DLQ (`SCHEMA_VALIDATION_FAILED`) | `test_schema_and_contract_violations`, `test_simulator_mode_boundary_faults_and_validator` (`test_simulator_dryrun.py`), Host PoC Part D (`bad_ec=1` với `EC_w=-0.5`, `pg_fault_rows_count=0`) | **PASS** |
| `DLQ-05` | Ngoài miền vật lý `VWC` (`< 0.0` hoặc `> 1.0`) | Q1 bỏ qua; Q2 ghi DLQ (`SCHEMA_VALIDATION_FAILED`) | `test_schema_and_contract_violations`, `test_simulator_mode_boundary_faults_and_validator` | **PASS** |
| `DLQ-06` | Sai `cell_id` ngoài `CELL_000..CELL_041` (`UNKNOWN_CELL_ID`) | Q1 bỏ qua; Q2 ghi DLQ | `test_schema_and_contract_violations`, `test_q2_classify_routes_valid_11col_bronze_and_all_dlq_error_codes`, `test_load_station_states_42_cells_500_stations` | **PASS** |
| `DLQ-07` | JSON gãy / `event_uuid` sai / trường lạ (`MALFORMED_JSON` / `INVALID_EVENT_UUID` / `SCHEMA_VALIDATION_FAILED`) | Q1 bỏ qua an toàn; Q2 ghi DLQ đúng 1 lần | `test_schema_and_contract_violations`, `test_dlq_record_conforms_to_dlq_v4_schema`, Host PoC Part D (`malformed=1`, `sensor_dlq` tăng `4 -> 8`, `pg_fault_rows_count=0`) | **PASS** |
| `DLQ-08` | Trùng `event_uuid` / An toàn Idempotency | PG `ON CONFLICT (event_uuid, event_time) DO NOTHING`; Silver `MERGE` khử trùng không lỗi `CardinalityViolation` | `test_q3_dedup_silver_records_removes_duplicate_event_uuids` (`test_q2_q3_pipeline.py`), `test_pre_dedup_station_latest_ignores_late_rows_and_uses_partition_order` (`test_state_machine_core.py`), Host PoC P3 (`duplicate_uuids_count=0`) | **PASS** |

### 3.2. Bảng B — Kịch bản PoC P2 & PoC P3 (`P2-01`, `P3-01`)

| PoC ID | Kịch bản kiểm thử & Ngưỡng PASS | Kết quả thực thi Gate 2C | Trạng thái |
| :--- | :--- | :--- | :---: |
| `P2-01` | Bơm burst `60,000+` bản tin cùng tải nền `50 msg/s`; xả consumer lag về `0` `< 5 phút` (`300s`); `OOMKilled=false` 100%; RAM Worker `< 85%` | Run `poc_p2_1797559243`: bơm `60,000` burst + `850` steady = `60,850` msgs (`pg_rows_added=60,850`); lag xả `10,150 -> 100 -> 0` trong **`49.685s`** (`< 300s`); Worker peak RAM `66.76%` / `71.42%` (`< 85%`); `7/7` container `OOMKilled=false` | **PASS** |
| `P3-01` | Tiêm lỗi `SIGKILL` giữa luồng đang tải; `0` dòng trùng/mất trong PG `realtime_decisions` & Silver; khôi phục chuẩn xác state từ RocksDB checkpoint; `OOMKilled=false` | Run `poc_p3_1797561351` (`test_p3_sigkill_idempotency.py`): `SIGKILL v4-spark-worker-1` lúc `02:35:56.068Z`, khởi động lại lúc `02:36:04.388Z` (~`8.32s`), `executor 2` gia nhập lúc `02:36:08Z`, Spark app `app-20261218023451-0000` liên tục; `100/100` UUID duy nhất, `0` thiếu, `0` trùng; `1000/1000s` tổng thời lượng & `980/980s` thời lượng cảnh báo; `7/7` container `OOMKilled=false` | **PASS** |

---

## 4. Nhật ký lỗi & Khắc phục Gate 2C (Bug Report Log)

### `BUG-S2-01` — Độ trễ đuôi `p95` của PoC P4 Part A (`50 msg/s`) vượt ngưỡng `< 5,000 ms`

- **Mức độ:** `P0 — Blocker`
- **Trạng thái:** **`RESOLVED / CLOSED`** (đã xác minh qua 2 lượt chạy liên tiếp trên commit `5500bad`)
- **Mô tả hiện tượng:**
  - Trong các lượt đo đầu tiên của Gate 2C trên tải ổn định `50 msg/s`, độ trễ đầu-cuối `p95` đạt **`9,427.91 ms`** (`9.428s`, run gốc ấm máy) và **`5,445.09 ms`** sau đợt tinh chỉnh trung gian, vượt ngưỡng nghiệm thu `< 5,000 ms`.
- **Nguyên nhân gốc rễ (6 yếu tố cộng hưởng):**
  1. Harness kiểm thử ban đầu khởi tạo lại JVM Kafka producer theo từng nhịp tick tạo nhiễu độ trễ phía client.
  2. Gọi kép Spark action `batch_df.rdd.isEmpty()` trước `collect()` trong `foreachBatch` làm lặp lại quá trình thực thi DAG.
  3. RocksDB state store thực hiện full snapshot và nén `compactOnCommit=true` trên mỗi micro-batch `1.5s`.
  4. Cấu hình mặc định `kafka.fetch.max.wait.ms=500` kết hợp với `1 core/Worker` (`2` cores tổng cho `4` partition `sensor_data`) khiến mỗi micro-batch bị tuần tự hóa thành 2 đợt xử lý.
  5. Tranh chấp Fair Scheduler pool giữa Q1 (`minShare=1`) và Q2/Q3 (`ingest_silver`), Q2 & Q3 trùng pha trigger `30s`, cùng chi phí đóng/mở kết nối `psycopg2` trên từng micro-batch trong Q1.
  6. Bộ kiểm thử P4 Part A chưa có rào chờ đủ cả 3 query (`q1_fast`, `q2_bronze`, `q3_silver`) hoàn tất batch khởi tạo trước khi lấy mẫu độ trễ.
- **Biện pháp khắc phục (PR #24 `8293e96` & PR #25 `5500bad`):**
  - Nâng `SPARK_WORKER_CORES` lên `2` (`--total-executor-cores 4` khớp `4` partition Kafka); tắt `compactOnCommit` & `trackTotalNumberOfRows`, bật `changelogCheckpointing.enabled=true`, đặt `kafka.fetch.max.wait.ms=50`, `minBatchesToRetain=10`, `fileSink.log.compactInterval=20`, `maintenanceInterval=120s`.
  - Nâng pool `fast` lên `minShare=2` (`weight=100`); tách pha `Q3_TRIGGER_INTERVAL=60 seconds` khỏi Q2 (`30 seconds`); gắn tường minh `spark.scheduler.pool` trong `foreachBatch`; gỡ `batch_df.rdd.isEmpty()` chạy lặp DAG; bật tái sử dụng kết nối PostgreSQL (`reuse_conn=True`); bổ sung `PersistentKafkaProducer` và rào chờ `wait_for_streaming_queries_ready` cho `("q1_fast", "q2_bronze", "q3_silver")`.
- **Kết quả tái kiểm chứng sau khắc phục:**
  - Suite JSON (`poc_p4_a_1797571053`): **`p95 = 1,880.66 ms`** (`1880.656 ms`, `p50 = 1,158.97 ms`, `p99 = 2,167.40 ms`).
  - Pytest runner (`test_p4_part_a_steady_state_latency`): **`p95 = 2,937.36 ms`** (`2937.355 ms`, `p50 = 1,670.66 ms`, `p99 = 3,206.05 ms`).
  - Cả hai đều đạt sâu dưới ngưỡng `< 5,000 ms`, `7/7` container `OOMKilled=false` → **`CLOSED / PASS`**.
