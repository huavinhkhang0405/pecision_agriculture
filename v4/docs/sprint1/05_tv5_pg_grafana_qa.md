# Phiếu Nhiệm vụ & Cổng Nghiệm thu Sprint 1 — TV5 (PostgreSQL 16, Grafana & QA/PoC)

- **Người phụ trách:** TV5
- **Nhánh làm việc:** `feat/s1-tv5-pg-grafana-qa` (tách từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`)

---

## 1. Phạm vi & Sở hữu Tệp (`CODEOWNERS`)

- **ĐƯỢC PHÉP tạo / chỉnh sửa:**
  - `v4/sql/01_init_schema.sql`
  - `v4/grafana/provisioning/datasources/postgres.yml`
  - `v4/grafana/provisioning/dashboards/dashboards.yml`
  - `v4/grafana/dashboards/v4_irrigation_salinity.json`
  - `v4/tests/poc/test_p1_ram_oom_maint.py`
  - `v4/docs/tuning_changelog.md`
- **CẤM chỉnh sửa:**
  - Các tài liệu kế hoạch đã chốt trong `v4/docs/sprint1/`.
  - Mọi tệp V1–V3 ngoài `v4/` (`stitch_smart_irrigation_decision_platform/`, `tests/`, `src/`, `configs/`).
  - Các tệp thuộc TV1, TV2, TV3, TV4 (`docker-compose.yml`, `src/streaming/*`, `src/simulator/*`, `src/ml_batch/*`).

---

## 2. INPUT Bắt buộc

1. **Tài liệu Sprint 0 & Kiến trúc:**
   - `docs/v4_audit/01_hardware_env_audit.md` (cổng host `5433:5432` tránh `postgresql-x64-17` trên `5432`, Grafana cổng `3000:3000`).
   - `docs/v4_audit/03_v4_feasibility_risks.md` (Mục 2.3C & 4 — Rủi ro #5: bẫy `CardinalityViolation`, khóa `ACCESS EXCLUSIVE`, bẫy phân vùng `DEFAULT`, chuẩn `TIMESTAMPTZ` UTC, DDL view `valve_command`).
   - `docs/v4_audit/04_upgrade_execution_plan.md` (Mục 3 — Tiêu chí Pass PoC P1).
2. **Đồng bộ schema với TV2 & TV3:** Tên cột (`event_uuid`, `station_id`, `cell_id`, `raw_event_time`, `last_event_time`, `ec_w`, `ec_e_proxy_72h`, `vwc`, `rain_flag`, `virtual_valve_status`, `forecast_version`, `kafka_offset`).
3. **Môi trường máy cá nhân:** Python **3.11** (`.venv_v4`) + Docker nhẹ (`postgres:16-alpine` & `grafana/grafana-oss:11.x`) để kiểm chứng SQL và dashboard cục bộ.

---

## 3. OUTPUT Bắt buộc

### Giai đoạn A — Contract-First (Đẩy lên trước mốc T+2h để TV1/TV3 dùng)
1. **`v4/sql/01_init_schema.sql`** (thuần PostgreSQL 16, chuẩn `LF`, mọi mốc thời gian dùng **`TIMESTAMPTZ`** UTC):
   - Bảng phân vùng `realtime_decisions` (`PARTITION BY RANGE (raw_event_time)`), khóa chính / unique constraint chứa `(event_uuid, raw_event_time)` phục vụ `ON CONFLICT DO NOTHING`.
   - Khối **`DO $$ ... END $$;`** tạo phân vùng động theo UTC từ **`CURRENT_DATE - 2` đến `CURRENT_DATE + 7`** cộng phân vùng **`realtime_decisions_default DEFAULT`** (**TUYỆT ĐỐI KHÔNG hardcode ngày tĩnh**).
   - Bảng `station_current_status` với `station_id PRIMARY KEY`, `last_event_time TIMESTAMPTZ`, `kafka_offset BIGINT`, `virtual_valve_status`, `forecast_version`, `updated_at TIMESTAMPTZ`.
   - View fail-safe **`valve_command`**:
     - `effective_command`: nếu `now() - last_event_time > INTERVAL '60 seconds'` trả `'OFF'`, ngược lại trả `virtual_valve_status`.
     - Xuất kèm `raw_command`, `last_event_time`, `forecast_version`, `(now() - last_event_time > INTERVAL '60 seconds') AS is_failsafe_expired`.

### Giai đoạn B — Grafana & Bộ kiểm chứng PoC P1 (Trước Gate 1B sáng T5)
2. **`v4/grafana/provisioning/datasources/postgres.yml`:** Tự động kết nối datasource PostgreSQL 16 trong mạng Docker (`url: postgres:5432`, `tlsMode: disable`, xác thực qua biến môi trường khớp `v4/.env.example`).
3. **`v4/grafana/provisioning/dashboards/dashboards.yml`:** Khai báo provider trỏ tới `/var/lib/grafana/dashboards` (hoặc `/etc/grafana/provisioning/dashboards/json` khớp mount Compose TV1).
4. **`v4/grafana/dashboards/v4_irrigation_salinity.json`:** Dashboard tối thiểu có 4 panel: (1) Tổng số trạm `ON`/`OFF` từ `valve_command`; (2) Trạm đang bị fail-safe `is_failsafe_expired = true`; (3) Diễn biến `ec_w`, `ec_e_proxy_72h`, `vwc`; (4) Bảng trạng thái hiện tại từ `station_current_status`.
5. **`v4/tests/poc/test_p1_ram_oom_maint.py`** (gắn marker `@pytest.mark.poc` để CI mặc định bỏ qua khi chạy `v4/tests/unit`, chỉ chạy trên Host):
   - Kịch bản chạy PoC P1 (30 phút @ 50 msg/s + kích hoạt/kiểm tra `maint` mỗi 5 phút):
     - Kiểm tra `docker inspect` mọi container trong cụm có `State.OOMKilled == False`.
     - Đọc `docker stats --no-stream` ghi nhận RSS từng container và tổng RSS so với trần WSL2 (`6.3 GiB`).
     - Kiểm tra dung lượng đĩa Shared Volume + Kafka segment (xác nhận segment roll ở ngưỡng `32 MB`, tổng dự án `< 5.5 GB`).
     - Xác nhận PostgreSQL 16 có bản ghi mới trong `realtime_decisions` và view `valve_command` trả kết quả hợp lệ.
6. **`v4/docs/tuning_changelog.md`:** Nhật ký cấu hình & kết quả đo benchmark (mẫu bảng ghi nhận cho Gate 1C: `docker stats`, `OOMKilled`, dung lượng đĩa, thông số đã tinh chỉnh).

---

## 4. Cổng Nghiệm thu 3 Lớp (Acceptance Criteria)

### Lớp 1 — Kiểm tra Tự động trên GitHub Actions CI (`v4-ci.yml`)
- Bật service `postgres:16-alpine` trên CI, nạp `v4/sql/01_init_schema.sql` → exit code `0`.
- Query kiểm chứng tự động trên CI sau khi chạy SQL:
  - Số lượng partition của `realtime_decisions` tối thiểu `11` (`10` ngày động `CURRENT_DATE - 2 .. CURRENT_DATE + 7` + `1` `DEFAULT`).
  - Insert 1 dòng vào `station_current_status` có `last_event_time = now() - INTERVAL '65 seconds'` với `virtual_valve_status = 'ON'` → `SELECT effective_command, is_failsafe_expired FROM valve_command` phải trả về `('OFF', true)`.
- Validate JSON/YAML PASS cho các tệp Grafana provisioning & dashboard.
- `ruff check --select E9,F63,F7,F82 v4/tests/poc/test_p1_ram_oom_maint.py` → exit code `0`.

### Lớp 2 — Checklist Review Logic của TV1 (chỉ thực hiện khi CI đã XANH)
1. `01_init_schema.sql` dùng khối `DO $$ ... END $$;` động theo `CURRENT_DATE` (UTC), **không** chứa ngày tĩnh.
2. Toàn bộ cột thời gian là `TIMESTAMPTZ` (không dùng `TIMESTAMP WITHOUT TIME ZONE`).
3. PK/Unique index của `realtime_decisions` chứa `(event_uuid, raw_event_time)` đúng chuẩn bảng phân vùng PostgreSQL 16.
4. Grafana datasource dùng hostname nội bộ Docker `postgres:5432` (chỉ host Windows mới dùng `localhost:5433`).
5. `test_p1_ram_oom_maint.py` gắn `@pytest.mark.poc` và kiểm tra đủ `OOMKilled`, `docker stats`, dung lượng đĩa `< 5.5 GB`, Kafka segment `32 MB`.

### Lớp 3 — Kiểm chứng Tích hợp trên Host (Gate 1C)
- TV1 chạy `pytest -m poc v4/tests/poc/test_p1_ram_oom_maint.py` trên cụm Docker thật: **PASS 100%** (`0` `OOMKilled`, đĩa `< 5.5 GB`); truy cập `http://localhost:3000` thấy Grafana tự nhận datasource PostgreSQL 16 và hiển thị dữ liệu thật.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI đỏ (SQL lỗi hoặc fail-safe view không chuyển `OFF` sau `60s`); hardcode ngày phân vùng tĩnh trong `01_init_schema.sql`; dùng `TIMESTAMP` không có múi giờ; chỉnh sửa `v4/docs/sprint1/` hoặc code V1–V3; trỏ Grafana datasource vào `localhost:5433` khiến container Grafana không nối được Postgres.
