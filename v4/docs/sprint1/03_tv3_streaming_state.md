# Phiếu Nhiệm vụ & Cổng Nghiệm thu Sprint 1 — TV3 (Core Streaming & State Machine)

- **Người phụ trách:** TV3
- **Nhánh làm việc:** `feat/s1-tv3-streaming-state` (tách từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`)

---

## 1. Phạm vi & Sở hữu Tệp (`CODEOWNERS`)

- **ĐƯỢC PHÉP tạo / chỉnh sửa:**
  - `v4/configs/agronomic_bentre_travinh.yaml`
  - `v4/src/streaming/state_machine_core.py`
  - `v4/src/streaming/q1_fast_path.py`
  - `v4/src/streaming/q2_bronze_dlq.py`
  - `v4/src/streaming/q3_silver.py`
  - `v4/src/streaming/maint_worker.py`
  - `v4/tests/unit/test_tv3_state_machine_core.py`
- **CẤM chỉnh sửa:**
  - Mọi tệp V1–V3 ngoài `v4/` (`src/`, `configs/`, `java-dl4j/`, `tests/`).
  - `v4/src/streaming/app.py` (TV1), `v4/src/streaming/contract_validator.py` (TV2), `v4/sql/` (TV5), `v4/src/ml_batch/` (TV4).

---

## 2. INPUT Bắt buộc

1. **Tài liệu Thiết kế & Kiểm soát Rủi ro:**
   - `docs/v4_audit/03_v4_feasibility_risks.md` (Mục 2.2, 2.3, 4 — Rủi ro #2, #3, #5: `RocksDBStateStoreProvider`, không Watermark trên Q1, pre-dedup `station_current_status`, `spark.newSession()` cho `maint`, `maxBytesPerTrigger=8m`).
   - `docs/v4_audit/04_upgrade_execution_plan.md` (Mục 3 — Tuần 1 skeleton Q1/Q2/Q3 + `maint`).
2. **Hợp đồng Gate 1A nhận lúc T+2h (không cần chờ Spark chạy mới code được):**
   - Từ **TV2:** `v4/configs/schemas/telemetry.v4.json`, `dlq_record.v4.json`, `v4/tests/fixtures/sample_telemetry.jsonl`.
   - Từ **TV4:** `v4/tests/fixtures/forecasts/date=2026-12-15.json` (format dự báo UTC+7).
   - Từ **TV5:** `v4/sql/01_init_schema.sql` (tên bảng/cột `realtime_decisions`, `station_current_status`, `TIMESTAMPTZ`).
3. **Môi trường máy cá nhân (KHÔNG bắt buộc cài Spark/Docker):**
   - Python **3.11** (`.venv_v4`) với `pytest`, `pyyaml==6.0.2`, `pandas==2.2.3`, `numpy==1.26.4`.

---

## 3. OUTPUT Bắt buộc

1. **`v4/configs/agronomic_bentre_travinh.yaml`:**
   - Định nghĩa ngưỡng mặn theo chuẩn **FAO-29 / TCVN 6773:2000** cho lúa ven biển Bến Tre – Trà Vinh, tham số Debouncing (`k_on: 3`, `k_off: 6`), Hysteresis (`vwc_on`, `vwc_off`, `ec_w_max`, `ec_e_flush_threshold`), và cửa sổ vòng `72` giờ.
2. **`v4/src/streaming/state_machine_core.py` (Mô-đun thuần Python — CẤM import `pyspark`):**
   - Tách toàn bộ lõi nghiệp vụ để chạy `pytest` độc lập trên máy cá nhân và CI:
     - **Sắp xếp tất định:** sort batch sự kiện của trạm theo `(raw_event_time, kafka_offset)` tăng dần.
     - **Xử lý bản tin đến trễ (`dt <= 0`):** bỏ qua cập nhật state và **KHÔNG** reset bộ đếm `k_on`/`k_off` đang tích lũy.
     - **Mảng vòng 72 ô giờ:** khi `curr_hour > last_hour`, dọn `0` từ `last_hour + 1` đến `min(curr_hour, last_hour + 72)` theo `epoch_hour % 72` **TRƯỚC** khi cộng `min(dt, 60s)` vào ô hiện tại.
     - **Debouncing (`k_on=3`, `k_off=6`) & Hysteresis:** chuyển đổi trạng thái `ON`/`OFF` nhất quán với `EC_w`, `VWC`, `rain_flag` và proxy `EC_e` 72h.
     - **Pre-dedup PostgreSQL sink:** hàm `dedup_latest_station_rows(rows)` giữ đúng **1 dòng duy nhất** có `(raw_event_time, kafka_offset)` lớn nhất cho mỗi `station_id` (ngăn lỗi `CardinalityViolation`).
     - **Đọc Forecast JSON UTC+7 an toàn:** hàm đọc `forecasts/date=YYYY-MM-DD.json` **tuyệt đối không cache âm trạng thái `UNKNOWN`** nếu file chưa tồn tại hoặc lỗi đọc tạm thời.
3. **`v4/src/streaming/q1_fast_path.py` (Skeleton + gắn `state_machine_core.py`):**
   - Đọc Kafka `sensor_data`, gọi validator TV2, giữ cột `kafka_offset`.
   - **Không đặt `.withWatermark(...)`** trên Q1; dùng `applyInPandasWithState(..., GroupStateTimeout.NoTimeout)`.
   - `Trigger(processingTime="1.5 seconds")`, pool `fast`.
   - `foreachBatch`: gọi `dedup_latest_station_rows` trước khi `execute_values` `UPSERT` vào `station_current_status` và `INSERT ... ON CONFLICT (event_uuid, raw_event_time) DO NOTHING` vào `realtime_decisions` trong **1 transaction `psycopg2`** (dùng `TIMESTAMPTZ` UTC).
4. **`v4/src/streaming/q2_bronze_dlq.py` (Skeleton):**
   - Đọc Kafka `sensor_data`, tách nhánh hợp lệ ghi Delta Bronze (`/data/lakehouse/bronze`) với `.coalesce(1)` và nhánh không hợp lệ (parse/schema/biên `[-24h, +5s]`) đẩy vào Kafka `sensor_data_dlq`.
   - Là **đầu mối duy nhất** ghi DLQ trong toàn hệ thống.
5. **`v4/src/streaming/q3_silver.py` (Skeleton):**
   - Đọc stream từ Delta Bronze với `maxBytesPerTrigger="8m"` (chống Head-of-Line Blocking), chuẩn hóa và ghi Delta Silver (`/data/lakehouse/silver`).
6. **`v4/src/streaming/maint_worker.py` (Skeleton):**
   - Tạo session cô lập bằng **`spark.newSession()`**, ép `spark.sql.shuffle.partitions=32`, chạy trên pool `maint` mỗi 5 phút (ở Sprint 1 thực hiện kiểm tra nhẹ Delta/PG không khóa Driver).
7. **`v4/tests/unit/test_tv3_state_machine_core.py`:**
   - Bộ unit test bắt buộc kiểm chứng: (i) Debouncing `k_on=3` và `k_off=6`; (ii) Hysteresis vùng giữa không dao động; (iii) Bản tin đến trễ `dt <= 0` không reset `k_off`; (iv) Tie-break `dt == 0` theo `kafka_offset`; (v) Gap `96h` xóa sạch mảng vòng 72 ô trước khi tích lũy; (vi) `dedup_latest_station_rows` loại trùng `station_id`; (vii) Không negative-caching `UNKNOWN` khi file forecast xuất hiện trễ.

---

## 4. Cổng Nghiệm thu 3 Lớp (Acceptance Criteria)

### Lớp 1 — Kiểm tra Tự động trên GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src/streaming v4/tests/unit/test_tv3_state_machine_core.py` → exit code `0`.
- Validate YAML PASS cho `v4/configs/agronomic_bentre_travinh.yaml`.
- `pytest v4/tests/unit/test_tv3_state_machine_core.py` trên Python **3.11** (không cần Spark) → **100% PASS**, exit code `0`.

### Lớp 2 — Checklist Review Logic của TV1 (chỉ thực hiện khi CI đã XANH)
1. `maint_worker.py` bắt buộc gọi `spark.newSession()` và cấu hình `spark.sql.shuffle.partitions=32` (không dùng chung config/state session với Q1).
2. `q1_fast_path.py` **không** có `.withWatermark(...)`, dùng `GroupStateTimeout.NoTimeout`, trigger `1.5 seconds`, và thực hiện pre-dedup theo `station_id` trước `UPSERT` `station_current_status`.
3. `q2_bronze_dlq.py` là nơi duy nhất ghi ra `sensor_data_dlq` (Q1 và Q3 không ghi DLQ).
4. `q3_silver.py` cấu hình `maxBytesPerTrigger="8m"` (không để mặc định hoặc `16m` gây nghẽn 2 CPU slot).
5. `state_machine_core.py` không import `pyspark`, dọn mảng 72 ô trước khi cộng `min(dt, 60s)`, và không cache âm `UNKNOWN`.

### Lớp 3 — Kiểm chứng Tích hợp trên Host (Gate 1C)
- Chạy cùng `app.py` của TV1 trong `test_p1_ram_oom_maint.py` (30 phút @ 50 msg/s + `maint` mỗi 5 phút):
  - Q1/Q2/Q3 chạy ổn định, `realtime_decisions` & `station_current_status` có bản ghi mới trong PostgreSQL 16, `0` lỗi `CardinalityViolation`, `0` `OOMKilled`, `maint` hoàn tất không treo Driver.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI đỏ; ghép logic Debouncing/Hysteresis vào trong file PySpark khiến CI không chạy được `pytest` thuần Python; quên pre-dedup `station_current_status`; quên `spark.newSession()` ở `maint_worker.py`; thêm `.withWatermark` vào Q1; sửa tệp ngoài phạm vi TV3.
