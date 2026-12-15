# Phiếu Nhiệm vụ & Cổng Nghiệm thu Sprint 1 — TV2 (Data Contract & Simulator)

- **Người phụ trách:** TV2
- **Nhánh làm việc:** `feat/s1-tv2-contract-sim` (tách từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`)

---

## 1. Phạm vi & Sở hữu Tệp (`CODEOWNERS`)

- **ĐƯỢC PHÉP tạo / chỉnh sửa:**
  - `v4/configs/schemas/telemetry.v4.json`
  - `v4/configs/schemas/dlq_record.v4.json`
  - `v4/configs/v4_contract.yaml`
  - `v4/configs/stations_500.yaml`
  - `v4/src/simulator/tidal_salinity_model.py`
  - `v4/src/simulator/kafka_telemetry_sim.py`
  - `v4/src/streaming/contract_validator.py`
  - `v4/tests/fixtures/sample_telemetry.jsonl`
  - `v4/tests/unit/test_tv2_contract_validator.py`
- **CẤM chỉnh sửa:**
  - Mọi tệp V1–V3 ngoài `v4/` (`configs/schemas/*.v1.json`, `src/simulation/`, `src/edge/`, `tests/`).
  - Các tệp thuộc TV1, TV3, TV4, TV5 (`app.py`, `q1..q3/maint`, `ml_batch/`, `sql/`, `grafana/`, `docker-compose.yml`).

---

## 2. INPUT Bắt buộc

1. **Tài liệu & Mã nguồn tham khảo (chỉ đọc):**
   - `docs/v4_audit/02_codebase_gap_analysis.md` (Mục 2.1 & 2.2: sửa độ lệch field giữa `iot_telemetry_generator.py` và schema; đồng nhất kiểu `station_id`/`cell_id` giữa telemetry và DLQ).
   - `configs/schemas/telemetry.v1.json` & `configs/schemas/dlq_record.v1.json` (khung JSON Schema Draft-07).
   - `src/simulation/iot_telemetry_generator.py` & `src/edge/edge_sensor_node.py` (tham khảo mô hình pacing `MonotonicPacer`).
2. **Môi trường máy cá nhân (KHÔNG cần cài Spark hay Docker):**
   - Python **3.11** (`.venv_v4`) với `pytest`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `numpy==1.26.4`, `confluent-kafka==2.5.3`.

---

## 3. OUTPUT Bắt buộc

### Giai đoạn A — Contract-First (Đẩy lên để TV1/TV3 dùng trước mốc T+2h)
1. **`v4/configs/schemas/telemetry.v4.json`** (JSON Schema Draft-07, `additionalProperties: false`):
   - Bắt buộc các trường: `schema_version` (`"telemetry.v4"`), `event_uuid` (UUID v4 — **tuyệt đối không hash từ payload**), `station_id` (chuỗi `^ST_[0-9]{3}$`), `cell_id` (chuỗi thống nhất kiểu với `dlq_record.v4.json`), `raw_event_time` (ISO-8601 UTC `date-time`), `EC_w` (`number >= 0`, dS/m hoặc g/L theo chuẩn tài liệu), `VWC` (`number [0.0, 1.0]`), `rain_flag` (`boolean`), `temperature_c`, `humidity_pct`.
2. **`v4/configs/schemas/dlq_record.v4.json`:**
   - Đồng nhất 100% kiểu `station_id` và `cell_id` với `telemetry.v4.json` (không lặp lại lỗi `integer` vs `string` của `v1`).
   - Bổ sung `error_code` (`SCHEMA_ERROR`, `PARSE_ERROR`, `TIMESTAMP_OUT_OF_BOUNDS`), `log_append_time`, `source_partition`, `source_offset`, `raw_payload`.
3. **`v4/configs/stations_500.yaml`:**
   - Danh mục đúng **500 trạm** thuộc vùng **Bến Tre – Trà Vinh** (`ST_001`..`ST_500`), mỗi trạm gắn `cell_id`, `province` (`Ben Tre` / `Tra Vinh`), `lat`, `lon`, `tidal_phase_rad`, `salinity_zone`.
4. **`v4/tests/fixtures/sample_telemetry.jsonl`:**
   - Khoảng **1.000 dòng JSONL** gồm đầy đủ 3 nhóm dữ liệu để TV3 test offline:
     - Bản tin hợp lệ (chuẩn biên thời gian, phân bố đều các trạm & trạng thái mặn/mưa).
     - Bản tin trễ hợp lệ (`10–90s` so với `log_append_time`, vẫn nằm trong `[-24h, +5s]`).
     - Bản tin lỗi (sai JSON, thiếu trường bắt buộc, `raw_event_time < log_append_time - 24h`, `raw_event_time > log_append_time + 5s`).

### Giai đoạn B — Hoàn thiện Simulator & Validator (Trước Gate 1B sáng T5)
5. **`v4/configs/v4_contract.yaml`:** Quy định `time_source: LogAppendTime`, `allowed_time_skew_past_hours: 24`, `allowed_time_skew_future_seconds: 5`, `dlq_single_writer: Q2`, `debouncing: {k_on: 3, k_off: 6}`, tên topic `sensor_data` (4 partitions) và `sensor_data_dlq`.
6. **`v4/src/streaming/contract_validator.py`** (thuần Python, không import PySpark ở mức top-level để chạy CI/unit test nhẹ):
   - Hàm `validate_telemetry_record(raw_payload: str, log_append_time_utc: datetime) -> ValidationResult`:
     - Parse JSON & validate theo `telemetry.v4.json`.
     - Kiểm tra biên thời gian `log_append_time - 24h <= raw_event_time <= log_append_time + 5s`.
     - Trả về `is_valid=True` hoặc mã lỗi DLQ cụ thể (`PARSE_ERROR`, `SCHEMA_ERROR`, `TIMESTAMP_OUT_OF_BOUNDS`).
7. **`v4/src/simulator/tidal_salinity_model.py`:** Mô hình sóng mặn bán nhật triều chu kỳ `~12.42h` theo `tidal_phase_rad` của từng trạm + `rain_flag` + biến thiên `VWC`.
8. **`v4/src/simulator/kafka_telemetry_sim.py`:**
   - Phát đạt **50 msg/s** ổn định vào Kafka (`sensor_data`) bằng `confluent-kafka` (hỗ trợ `--dry-run` xuất ra stdout/JSONL để test không cần Kafka broker).
   - Hỗ trợ inject bản tin trễ (`10–90s`) và tỷ lệ bản tin lỗi biên/schema phục vụ Q2 DLQ.
9. **`v4/tests/unit/test_tv2_contract_validator.py`:** Test toàn bộ biên `[-24h, +5s]` (tại biên `-24h`, `-24h - 1s`, `+5s`, `+5s + 1s`), lỗi JSON, thiếu field, trùng kiểu `station_id`/`cell_id` với DLQ, và chạy qua `v4/tests/fixtures/sample_telemetry.jsonl` + kiểm tra 500 trạm trong `stations_500.yaml`.

---

## 4. Cổng Nghiệm thu 3 Lớp (Acceptance Criteria)

### Lớp 1 — Kiểm tra Tự động trên GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src/simulator v4/src/streaming/contract_validator.py v4/tests/unit/test_tv2_contract_validator.py` → exit code `0`.
- Validate JSON/YAML PASS cho `telemetry.v4.json`, `dlq_record.v4.json`, `v4_contract.yaml`, `stations_500.yaml`, `sample_telemetry.jsonl`.
- `pytest v4/tests/unit/test_tv2_contract_validator.py` trên Python **3.11** → **100% PASS**, exit code `0`.
- Kiểm tra biên giới file PASS (chỉ chạm các tệp được cấp quyền của TV2).

### Lớp 2 — Checklist Review Logic của TV1 (chỉ thực hiện khi CI đã XANH)
1. `event_uuid` được sinh ngẫu nhiên (UUID v4) ở Simulator, **không** dùng `md5/sha256` của payload (tránh nhầm 2 lần đo giống nhau là trùng lặp).
2. Kiểu dữ liệu `station_id` và `cell_id` khớp 100% giữa `telemetry.v4.json`, `dlq_record.v4.json` và `stations_500.yaml`.
3. `contract_validator.py` tính biên `[-24h, +5s]` so với **`LogAppendTime`** (UTC), **không** dùng `datetime.now()` của máy Worker để kiểm tra độ lệch.
4. `kafka_telemetry_sim.py` gửi `raw_event_time` chuẩn ISO-8601 có múi giờ UTC (`Z` hoặc `+00:00`) và không có lỗi lệch field như V1 (`iot_telemetry_generator.py`).
5. `sample_telemetry.jsonl` có đúng 3 nhóm bản tin (chuẩn, trễ `10–90s`, lỗi biên/schema) để TV3 test.

### Lớp 3 — Kiểm chứng Tích hợp trên Host (Gate 1C)
- Chạy `kafka_telemetry_sim.py --rate 50` trong container `simulator` đẩy vào `kafka:29092` suốt 30 phút của `test_p1_ram_oom_maint.py`: tốc độ thực tế đạt `50 ± 2 msg/s`, RSS container simulator `<= 256 MB`, `0` crash.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI đỏ; thiếu `test_tv2_contract_validator.py`; `station_id`/`cell_id` lệch kiểu giữa telemetry và DLQ; tạo `event_uuid` bằng hash payload; sửa `configs/schemas/*.v1.json` hoặc `src/simulation/`; chưa rebase từ `feat/v4-lean-lakehouse`.
