# Phiếu Nhiệm vụ & Cổng Nghiệm thu I-O-V — TV2 (Data Contract v4, Nông học An Giang–Đồng Tháp & Streaming Core)

- **Vai trò**: Core Dev 2 (`Data Contract & Streaming Logic`)
- **Mục tiêu Sprint 1**: Chốt Data Contract v4 (**Gate 1A**), nâng cấp thông số nông học lúa phù sa/phèn An Giang – Đồng Tháp kèm kịch bản `EC_w` cực đoan, tách lõi xử lý trạng thái thuần Python (`state_machine_core.py`) để kiểm thử độc lập trên CI/máy cá nhân, và hoàn thiện skeleton Q1/Q2/Q3 + `maint_worker.py` (**Gate 1B**).

---

## 1. Phạm vi & Nhánh Git

- **Nhánh làm việc**: `feat/s1-tv2-contract-streaming` (tạo từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`).
- **Thư mục / Tệp ĐƯỢC PHÉP sửa**:
  - `v4/configs/schemas/telemetry.v4.json`, `v4/configs/schemas/dlq_record.v4.json`
  - `v4/configs/v4_contract.yaml`, `v4/configs/agronomic_angiang_dongthap.yaml`
  - `v4/src/streaming/contract_validator.py`, `v4/src/streaming/state_machine_core.py`
  - `v4/src/streaming/q1_fast_path.py`, `v4/src/streaming/q2_bronze_dlq.py`, `v4/src/streaming/q3_silver.py`, `v4/src/streaming/maint_worker.py`
  - `v4/tests/unit/test_contract_validator.py`, `v4/tests/unit/test_state_machine_core.py`
- **Tệp CẤM sửa**:
  - Toàn bộ tệp V1–V3 ngoài `v4/` (`src/`, `configs/`, `tests/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`).
  - `.github/*`, `v4/docker-compose.yml`, `v4/Dockerfile*`, `v4/sql/*`, `v4/src/streaming/app.py` (TV1), `v4/src/simulator/*`, `v4/src/ml_batch/*` (TV3).

---

## 2. INPUT Bắt buộc (Đầu vào & Kế thừa từ V1–V3)

### 2.1. Bảng Kế thừa & Nâng cấp từ V1–V3

| Tệp nguồn V1–V3 | Đích trong `v4/` | Điểm cần chỉnh sửa cụ thể |
| --- | --- | --- |
| `configs/schemas/telemetry.v1.json` | `v4/configs/schemas/telemetry.v4.json` | Giữ `cell_id` regex `^CELL_[0-9]{3}$` (`CELL_000`–`CELL_041`) và `additionalProperties: false`; bổ sung `station_id`, `event_uuid` (**không** dùng payload hash), `raw_event_time` (ISO-8601), `EC_w` (độ mặn nước tưới), `VWC` (độ ẩm đất), `rain_flag` (boolean). |
| `configs/schemas/dlq_record.v1.json` | `v4/configs/schemas/dlq_record.v4.json` | Sửa lỗi mâu thuẫn kiểu dữ liệu V1 (`cell_id` là `["integer", "null"]` ở V1 -> đồng nhất thành `["string", "null"]` khớp `telemetry.v4.json`), bổ sung `station_id`, `event_uuid`, `log_append_time`, `rejection_reason`. |
| `configs/temporal_contract.yaml` & `configs/dlq_contract.yaml` | `v4/configs/v4_contract.yaml` | Chuyển chuẩn thời gian ingestion sang `LogAppendTime` Kafka; quy định kẹp biên `raw_event_time` trong `[-24h, +5s]` so với `LogAppendTime`; quy định **duy nhất Q2** được ghi DLQ; khai báo tham số Debouncing `k_on=3`, `k_off=6`, cửa sổ 72h. |
| `configs/agronomic_profiles/rice_alluvial.yaml` | `v4/configs/agronomic_angiang_dongthap.yaml` | Kế thừa nguyên thông số lúa `OM5451` đất phù sa An Giang – Đồng Tháp (`root_depth=0.3m`, `pwp=0.18`, `mad=0.28`, `fc=0.38`, `saturation=0.52`, `efficiency=0.75`, `max_application_mm=45.0`, `awd_cycle_max_dry_days=5`); bổ sung phân vùng đất phù sa & phèn/sét nặng cùng ngưỡng `EC_w` cực đoan theo FAO-29 / TCVN 6773:2000 và luật rửa mặn. |

### 2.2. Hợp đồng/Fixture nhận ở mốc Gate 1A & Môi trường máy cá nhân
- **Từ TV1 (Gate 1A)**: `.github/workflows/v4-ci.yml` đã chạy xanh trên repo và DDL `v4/sql/01_init_schema.sql` (`realtime_decisions`, `station_current_status`).
- **Từ TV3 (Gate 1A)**: `v4/configs/stations_500.yaml`, `v4/tests/fixtures/sample_telemetry.jsonl` (~1.000 dòng chuẩn/trễ/lỗi), và mock `v4/tests/fixtures/forecasts/date=YYYY-MM-DD.json` (UTC+7).
- **Môi trường máy cá nhân TV2**: Chỉ cần **Python 3.11 + `pytest` + `jsonschema==4.23.0` + `pyyaml==6.0.2`** (tuyệt đối **không** cần cài Spark hay dựng cụm Docker trên máy cá nhân).

---

## 3. OUTPUT Bắt buộc (Sản phẩm bàn giao)

### Mốc Gate 1A
1. **`v4/configs/schemas/telemetry.v4.json`**: JSON Schema Draft-07 với `additionalProperties: false`, khóa kiểu `cell_id` (`^CELL_[0-9]{3}$`), `station_id`, `event_uuid`, `raw_event_time`, `EC_w`, `VWC`, `rain_flag`.
2. **`v4/configs/schemas/dlq_record.v4.json`**: Khớp kiểu `cell_id` (`["string", "null"]`), bắt buộc `error_code`, `source_topic`, `source_partition`, `source_offset`, `log_append_time`, `raw_payload`.
3. **`v4/configs/v4_contract.yaml`**: Tham số chuẩn cho validator & Q1/Q2/Q3 (`bounds_hours_past: 24`, `bounds_seconds_future: 5`, `dlq_owner: "q2_bronze_dlq"`, `k_on: 3`, `k_off: 6`, `ec_window_hours: 72`).

### Mốc Gate 1B
4. **`v4/configs/agronomic_angiang_dongthap.yaml`**: Giữ các ngưỡng đất `OM5451` An Giang – Đồng Tháp từ `rice_alluvial.yaml` + thêm ngưỡng `EC_w` cực đoan (ngưỡng an toàn, cảnh báo, khóa tưới, ngưỡng rửa mặn khi `rain_flag=true`).
5. **`v4/src/streaming/contract_validator.py`**:
   - Hàm thuần Python validate JSON payload theo `telemetry.v4.json`, kiểm tra `event_uuid` hợp lệ, kiểm tra biên `raw_event_time` trong `[-24h, +5s]` so với `log_append_time`.
   - Trả về kết quả phân loại `(is_valid, error_code, parsed_record)` để Q2 định tuyến vào DLQ hoặc Bronze.
6. **`v4/src/streaming/state_machine_core.py`** *(Mô-đun thuần Python — không import `pyspark`)*:
   - Order events deterministically by `(raw_event_time, kafka_partition, kafka_offset)`; offsets are only comparable within a partition. Ignore late events without incorrectly resetting `k_off`; retain `k_on=3` / `k_off=6` debouncing, hysteresis, the 72-hour ring buffer (clear `last_hour+1 .. min(curr_hour, last_hour+72)` before adding `min(dt, 60s)`), and UTC+7 forecast loading without negative-caching `UNKNOWN`.
7. **`v4/src/streaming/q1_fast_path.py`**:
   - Skeleton `Q1` đọc từ Kafka (không đặt `.withWatermark`, dùng `GroupStateTimeout.NoTimeout`), gọi `state_machine_core.py` trong `applyInPandasWithState`.
   - In `foreachBatch`, discard late events and pre-deduplicate `station_current_status` to one latest row per station by `(raw_event_time, kafka_partition, kafka_offset)` before `execute_values`, preventing PostgreSQL `CardinalityViolation`. Insert `realtime_decisions` with `ON CONFLICT (event_uuid, event_time) DO NOTHING`.
8. **`v4/src/streaming/q2_bronze_dlq.py`**:
   - Skeleton `Q2`: ghi Delta Bronze + là **đầu mối duy nhất** ghi các bản ghi vi phạm schema hoặc vượt biên `[-24h, +5s]` sang DLQ, sử dụng `.coalesce(1)` khi ghi batch.
9. **`v4/src/streaming/q3_silver.py`**:
   - Skeleton `Q3`: đọc Delta Bronze với `maxBytesPerTrigger=8m`, làm sạch và khử trùng theo `event_uuid` sang Delta Silver.
10. **`v4/src/streaming/maint_worker.py`**:
    - Hàm bảo trì dùng **`spark.newSession()`** với `spark.sql.shuffle.partitions=32` để chạy Delta `OPTIMIZE` / `VACUUM` và bảo trì phân vùng PostgreSQL lệch pha mà không khóa `Q1`.
11. **Unit tests độc lập**:
    - `v4/tests/unit/test_contract_validator.py`: test trên `v4/tests/fixtures/sample_telemetry.jsonl` (bản tin chuẩn, trễ `10–90s`, vượt biên `[-24h, +5s]`, sai schema).
    - `v4/tests/unit/test_state_machine_core.py`: cover `k_on=3` / `k_off=6` debouncing, `(raw_event_time, kafka_partition, kafka_offset)` ordering, late events not resetting `k_off`, clearing the 72-hour ring buffer after 96 hours without signal, and UTC+7 forecast loading without negative-caching `UNKNOWN`.

---

## 4. Cổng Nghiệm thu 3 Lớp (Chỉ PASS khi đạt 100%)

### Lớp 1 — GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src v4/tests` -> exit code `0`.
- Validate JSON/YAML toàn bộ file trong `v4/configs/` -> exit code `0`.
- `pytest v4/tests/unit/test_contract_validator.py v4/tests/unit/test_state_machine_core.py` trên **Python 3.11** -> **100% PASS, 0 skipped**.

### Lớp 2 — Checklist Review Logic của TV1 (chỉ chạy sau khi CI XANH)
1. **Không import `pyspark` trong `state_machine_core.py`**: Đảm bảo lõi trạng thái test được thuần Python.
2. **Q1 pre-deduplication and idempotency**: `q1_fast_path.py` excludes late events from status updates and keeps one latest row per station (`max(raw_event_time, kafka_partition, kafka_offset)`) before `execute_values`; `realtime_decisions` uses `ON CONFLICT (event_uuid, event_time) DO NOTHING`; Q1 does **not** use `.withWatermark(...)`.
3. **Một đầu mối DLQ & `[-24h, +5s]`**: Chỉ `q2_bronze_dlq.py` ghi DLQ; `contract_validator.py` kẹp `raw_event_time` đúng `[-24h, +5s]` so với `LogAppendTime` và `event_uuid` không phụ thuộc `payload_hash`.
4. **Mảng 72h & Forecast UTC+7**: Dọn vòng `last_hour+1..min(curr_hour, last_hour+72)` chạy **trước** bước cộng `min(dt, 60s)`; đọc forecast JSON theo ngày UTC+7 không cache âm `UNKNOWN`.
5. **Cô lập `maint_worker.py`**: Sử dụng `spark.newSession()` và cấu hình `shuffle.partitions=32`.

### Lớp 3 — Host Integration (Gate 1C trên máy TV1)
- Khi TV1 chạy `app.py` + simulator `50 msg/s`: Q1/Q2/Q3 và `maint` khởi chạy không lỗi `ImportError` / `SchemaMismatch` / `CardinalityViolation` / `OOMKilled`.
- Bản tin lỗi từ `sample_telemetry.jsonl` chỉ xuất hiện ở DLQ từ Q2; bản tin hợp lệ cập nhật `realtime_decisions` và `station_current_status` trên PostgreSQL 16.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI `v4-ci.yml` đỏ hoặc thiếu unit test cho `contract_validator.py` / `state_machine_core.py`.
- Sửa tệp ngoài phạm vi (như `configs/`, `src/`, `v4/docker-compose.yml`, `v4/src/streaming/app.py`).
- Dùng `.withWatermark` trên Q1 hoặc thiếu pre-dedup cho `station_current_status`.
- Dùng `payload_hash` làm `event_uuid` hoặc để `cell_id` lệch kiểu `integer` vs `string`.
