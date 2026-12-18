# Phiếu Nhiệm vụ Sprint 2 — TV4: QA Tester Độc lập (No-Docker, No-SQL, No-Git)

- **Người nhận việc**: TV4 (**Pure QA Tester**)
- **Nguyên tắc làm việc**: **Không** cần cài Docker, **không** cần chạy PostgreSQL/Spark trên máy cá nhân, **không** cần dùng Git CLI. Toàn bộ công việc thực hiện trên **Google Sheets dùng chung** và bàn giao trực tiếp cho **TV5 (`@honguyenlinhchise-beep`)** để chuyển sang Markdown trong `v4/docs/sprint2/` kèm ghi nhận đồng tác giả (`Co-authored-by:`).

---

## 0. Cách làm việc & Nộp bài (Quy trình 3 Tab Google Sheets)

1. TV4 làm việc trên **1 file Google Sheets dùng chung** với TV1 & TV5, gồm đúng **3 tab**:
   - **Tab 1 — `Test_Matrix_P4`** *(Ưu tiên giao sớm trong 24h đầu sau Gate 2A)*: Ma trận ca biên định lượng cho State Machine P4, làm đầu vào trực tiếp cho unit test của TV2 (`@Ngocc508`) và kịch bản tiêm lỗi của TV3 (`@BachVy`).
   - **Tab 2 — `Test_Plan_P2_P3_DLQ`** *(Hoàn tất trước Gate 2B)*: Bộ ca lỗi Data Contract / DLQ và bảng tiêu chí PASS/FAIL cho PoC P2 (burst/lag/RAM) & PoC P3 (`SIGKILL` idempotency).
   - **Tab 3 — `QA_Execution_S2`** *(Thực hiện tại Gate 2C)*: Nhật ký đối chiếu trực tiếp khi TV1 chạy PoC P2–P4 trên máy Host, kèm Bug Report (nếu có) và ký xác nhận QA Sign-off.
2. Sau khi điền xong từng tab, TV4 nhắn báo TV5 (`@honguyenlinhchise-beep`) và TV1 (`@huavinhkhang0405`) để TV5 xuất sang Markdown đặt vào `v4/docs/sprint2/` kèm dòng `Co-authored-by:` trong commit Git.

---

## 1. Bàn giao 4.1 (Ưu tiên nộp trong 24h đầu): `test_matrix_p4.md`

- **Mục đích**: Cung cấp bộ ca kiểm thử định lượng chuẩn xác cho TV2 viết unit test trong `v4/tests/unit/` và TV3 cấu hình bộ phát kịch bản trong `kafka_telemetry_sim.py`.
- **Tham chiếu ngưỡng chuẩn từ hợp đồng dự án**:
  - Schema đầu vào (`v4/configs/schemas/telemetry.v4.json`): `cell_id` (`CELL_000`–`CELL_041`), `station_id` (`STN_001`–`STN_500`), `event_uuid`, `raw_event_time` (UTC ISO-8601), `EC_w` (`0.0..50.0`), `VWC` (`0.0..1.0`), `rain_flag` (`true/false`).
  - Nông học (`v4/configs/agronomic_angiang_dongthap.yaml` & `v4/configs/v4_contract.yaml`):
    - `pwp = 0.18`, `mad = 0.28` (ngưỡng kích hoạt tưới ON), `fc = 0.38` (ngưỡng tắt tưới OFF), `saturation = 0.52`.
    - `k_on = 3` (cần 3 mẫu liên tiếp `VWC < 0.28` để chuyển `OFF -> ON`).
    - `k_off = 6` (cần 6 mẫu liên tiếp `VWC >= 0.38` hoặc `VWC >= 0.52` để chuyển `ON -> OFF`).
    - Độ mặn: `ec_w_safe_max = 1.5`, `ec_w_warning = 2.0`, `ec_w_lockout = 3.0`, `ec_e_72h_lockout = 3.0` dS/m; rửa mặn khi `rain_flag = true`, `EC_w <= 1.5`, `ec_e_72h > 1.5`, `VWC < 0.50` (`target_vwc_max`).
    - Ring buffer **72 giờ** (`max_dt_seconds_per_event = 60s`), fail-safe `valve_command = 'OFF'` khi mất tín hiệu **> 60 giây**.
- **Yêu cầu tối thiểu**: **>= 12 ca biên định lượng**, phủ đủ **4 nhóm bắt buộc**:
  1. **Nhóm A — Debouncing & Hysteresis** (`k_on=3`, `k_off=6`, giữ trạng thái trong vùng `[0.28, 0.38)`, khóa mặn `EC_w >= 3.0`, rửa mặn `rain_flag=true`).
  2. **Nhóm B — Bản tin trễ 10–90s** (đến muộn hơn `last_event_time` nhưng vẫn trong `[-24h, +5s]` → bỏ qua cập nhật state, **không** reset `k_on` / `k_off`).
  3. **Nhóm C — Mảng vòng 72h & Nghỉ 96h** (tích lũy `ec_e_72h`, cap `dt <= 60s`, nhảy khoảng lặng 96h xóa sạch các ô quá hạn, tính lại `ec_e_72h` mới).
  4. **Nhóm D — Fail-safe > 60s → OFF** (view `valve_command` trong PostgreSQL khi `now() - last_event_time > 60s`).

### Mẫu bảng Markdown chuẩn cho `v4/docs/sprint2/test_matrix_p4.md`

| Case ID | Nhóm | Mô tả bước / Chuỗi sự kiện | Input `timestamp` (UTC) | Input `ec_w` (dS/m) | Input `vwc` (`m3/m3`) | Input `rain` (`rain_flag`) | Expected `k_on` | Expected `k_off` | Expected `valve_status` | Expected `accumulated_72h` (`ec_e_72h`) | Expected `valve_command` (View > 60s) | Ghi chú / Reason Code |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `P4-01` | A. Debounce ON | Mẫu khô thứ 1–2 (`VWC < 0.28`) từ trạng thái `OFF` | `T0 + 0s`, `T0 + 10s` | `1.0` | `0.24` | `false` | `1 → 2` | `0` | `OFF` | `1.000` | `OFF` | `HOLD_OFF_DEBOUNCING_ON` |
| `P4-02` | A. Debounce ON | Mẫu khô thứ 3 liên tiếp (`VWC < 0.28`) | `T0 + 20s` | `1.0` | `0.24` | `false` | `0` *(reset sau ON)* | `0` | `ON` | `1.000` | `ON` | `DEBOUNCE_ON` |
| `P4-03` | A. Hysteresis | `VWC` tăng vào vùng trễ `[0.28, 0.38)` khi đang `ON` | `T0 + 30s` | `1.1` | `0.33` | `false` | `0` | `0` | `ON` | `~1.033` | `ON` | `HOLD_ON` (không tắt sớm) |
| `P4-04` | A. Debounce OFF | 5 mẫu ẩm liên tiếp (`VWC >= 0.38`) rồi mẫu thứ 6 | `T0 + 40s..90s` | `1.0` | `0.40` | `false` | `0` | `1..5 → 0` | `ON → OFF` | `~1.011` | `OFF` | `DEBOUNCE_OFF` ở mẫu thứ 6 |
| `P4-05` | A. Salinity Lockout | Độ mặn nước tưới vượt ngưỡng (`EC_w >= 3.0`) khi đang `ON` | `T0 + 100s` | `3.2` | `0.25` | `false` | `0` | `0` | `OFF` | `~1.230` | `OFF` | `SALINITY_LOCKOUT` (khóa ngay, không debounce) |
| `P4-06` | A. Leaching | Mưa ngọt (`rain_flag=true`, `EC_w <= 1.5`) khi `ec_e_72h > 1.5` & `VWC < 0.50` | `T0 + 110s..130s` | `0.8` | `0.35` | `true` | `1 → 2 → 0` | `0` | `ON` *(tại mẫu 3)* | `> 1.5` | `ON` | `RAIN_LEACHING_ON` |
| `P4-07` | B. Late 10–90s | Đang đếm `k_on=2` tại `T0+20s`; nhận bản tin trễ `T0-30s` (trễ 50s) | `T0 - 30s` *(sau `T0+20s`)* | `0.9` | `0.45` | `false` | `2` *(giữ nguyên)* | `0` | `OFF` | *(không đổi)* | `OFF` | `IGNORED_LATE_EVENT`, không reset `k_on` |
| `P4-08` | B. Late 10–90s | Đang đếm `k_off=4` tại `T0+80s`; nhận bản tin trễ `T0+10s` (trễ 70s) | `T0 + 10s` *(sau `T0+80s`)* | `1.0` | `0.20` | `false` | `0` | `4` *(giữ nguyên)* | `ON` | *(không đổi)* | `ON` | `IGNORED_LATE_EVENT`, không reset `k_off` |
| `P4-09` | C. 72h Ring Buffer | Tích lũy `EC_w=2.0` giờ `H0`, sau 2h có `EC_w=1.0` (cap `dt <= 60s`) | `T0`, `T0+2h`, `T0+2h+30s` | `2.0`, `1.0`, `1.0` | `0.30` | `false` | `...` | `...` | `...` | *(trung bình có trọng số `min(dt, 60s)`)* | `...` | Kiểm tra không vượt `dt=60s`/event |
| `P4-10` | C. 72h Expiration | Dữ liệu `EC_w=4.0` ở giờ `H0`, đọc tiếp tại `H0 + 73h` | `T0 + 73h` | `1.0` | `0.25` | `false` | `1` | `0` | `OFF` | `1.000` *(slot `H0` đã xóa)* | `OFF` | Slot quá 72h bị dọn sạch |
| `P4-11` | C. Silence Gap 96h | Mất tín hiệu **96 giờ** sau chu kỳ mặn cao (`EC_w=3.5`), gửi lại `EC_w=1.2` | `T0 + 96h` | `1.2` | `0.24` | `false` | `1` | `0` | `OFF` | `1.200` *(toàn bộ 72 slot reset)* | `OFF` | `ec_e_72h` sạch hoàn toàn dữ liệu cũ |
| `P4-12` | D. Fail-safe > 60s | Trạm đang `valve_status='ON'` tại `last_event_time`; đồng hồ hiện tại `now() = last_event_time + 65s` | `T0` *(truy vấn tại `T0+65s`)* | `1.0` | `0.25` | `false` | `0` | `0` | `ON` *(raw)* | `1.000` | **`OFF`** (`is_failsafe_expired=true`) | Kiểm tra view `valve_command` trong PG16 |

*(TV4 có thể thêm các ca phụ `P4-13+` cho `VWC >= 0.52` saturation debounce, tie-break cùng `raw_event_time` khác `kafka_partition`/`kafka_offset`, hoặc `soil_zones` phèn `ec_w_lockout_override=2.5`.)*

---

## 2. Bàn giao 4.2 (Trước Gate 2B): `test_plan_p2_p3_dlq.md`

### Phần A — Kiểm thử Data Contract & DLQ (Tối thiểu 8 ca lỗi)
*(Lưu ý ánh xạ mã lỗi thực tế trong `v4/src/streaming/contract_validator.py` để khớp 100% khi đối chiếu DLQ:)*

| DLQ Case ID | Loại lỗi QA | Mô tả payload tiêm lỗi | Mã lỗi kỳ vọng trong `contract_validator.py` | Kênh đích kỳ vọng | Ghi chú kiểm tra |
| --- | --- | --- | --- | --- | --- |
| `DLQ-01` | Đồng hồ tương lai (`> +5s` / `ERR_CLOCK`) | `raw_event_time = log_append_time + 10s` | `OUT_OF_BOUNDS_TIMESTAMP` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Không vào Bronze/Silver/PG |
| `DLQ-02` | Quá cũ (`< -24h`) | `raw_event_time = log_append_time - 25h` | `OUT_OF_BOUNDS_TIMESTAMP` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Biên `-24h` hợp lệ, `-24h01s` vào DLQ |
| `DLQ-03` | Thiếu trường bắt buộc | Thiếu `EC_w` hoặc `event_uuid` hoặc `VWC` | `MISSING_REQUIRED_FIELDS` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Q1 bỏ qua, Q2 ghi DLQ |
| `DLQ-04` | Ngoài miền vật lý (`EC_w`) | `EC_w = -0.5` hoặc `EC_w = 55.0` (ngoài `[0.0, 50.0]`) | `SCHEMA_VALIDATION_FAILED` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Vi phạm `telemetry.v4.json` |
| `DLQ-05` | Ngoài miền vật lý (`VWC`) | `VWC = 1.2` hoặc `VWC = -0.1` (ngoài `[0.0, 1.0]`) | `SCHEMA_VALIDATION_FAILED` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Vi phạm `telemetry.v4.json` |
| `DLQ-06` | Sai `cell_id` vùng triển khai | `cell_id = "CELL_099"` (ngoài `CELL_000`–`CELL_041`) | `UNKNOWN_CELL_ID` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Khóa cứng 42 ô An Giang – Đồng Tháp |
| `DLQ-07` | JSON gãy / `event_uuid` sai / trường lạ | JSON lỗi cú pháp hoặc `event_uuid` không phải UUID hoặc thêm field lạ (`additionalProperties: false`) | `MALFORMED_JSON` / `INVALID_EVENT_UUID` / `SCHEMA_VALIDATION_FAILED` | Delta `telemetry_dlq` + Kafka `sensor_dlq` | Không dùng `payload_hash` làm UUID |
| `DLQ-08` | Trùng `event_uuid` khác `payload_hash` / nội dung | Hai bản tin khác `EC_w`/`VWC` nhưng dùng chung 1 `event_uuid` | Xử lý khử trùng tại Q1/Q3 (hoặc cảnh báo bất thường QA) | PG `ON CONFLICT DO NOTHING` / Silver `MERGE` | Xác nhận không nhân bản bản ghi & không crash pipeline |

### Phần B — Tiêu chí PASS/FAIL cho PoC P2 (Burst) & PoC P3 (`SIGKILL` Idempotency)

| Bài PoC | Kịch bản thực thi (TV1 chạy trên Host) | Chỉ số đo bắt buộc | Ngưỡng PASS | Điều kiện FAIL |
| --- | --- | --- | --- | --- |
| **PoC P2** | Bơm burst **60.000–100.000+ bản tin** vào `sensor_data` | 1. Consumer lag drain time & tiến độ Q1/Q2/Q3<br>2. `OOMKilled` tất cả container<br>3. RAM `docker stats` vs WSL2 `6.5 GB`<br>4. Số lượng file nhỏ Delta (`.coalesce(1)`) | Lag xả về `0`; `OOMKilled=false` 100%; tổng RAM trong ngân sách không thrash swap; Q3 đọc đều theo `maxBytesPerTrigger=8m` | Lag đứng yên/tăng vô hạn; bất kỳ container nào `OOMKilled=true`; lỗi `CardinalityViolation` hoặc tràn đĩa |
| **PoC P3** | Đang bơm tải ổn định, thực hiện `docker kill -s SIGKILL v4-spark-driver` rồi khởi động lại | 1. Số bản ghi trùng `(event_uuid, event_time)` trong `realtime_decisions`<br>2. Số dòng trùng `event_uuid` trong Delta Silver<br>3. Khôi phục state `k_on`/`k_off` & `ec_e_72h` từ RocksDB checkpoint | **0** dòng trùng ở PG `realtime_decisions` và Silver; state tiếp tục chuẩn xác sau restart; không lỗi `CardinalityViolation` | Có bản ghi trùng; mất/sai lệch hoàn toàn state 72h; query Q1/Q2/Q3 không tự phục hồi từ checkpoint |

---

## 3. Bàn giao 4.3 (Gate 2C): `qa_execution_report_s2.md`

Tại **Gate 2C**, khi TV1 chạy PoC P2, P3, P4 trên máy Host (có thể chia sẻ màn hình hoặc gửi log/dump SQL/CSV), TV4 điền **Tab 3 (`QA_Execution_S2`)** theo mẫu sau để TV5 xuất thành `v4/docs/sprint2/qa_execution_report_s2.md`:

| Execution ID | PoC / Case ID | Thời điểm chạy (UTC+7) | Kết quả thực đo trên Host | Kết quả kỳ vọng | Trạng thái (`PASS` / `FAIL`) | Mã Bug (nếu `FAIL`) | Người đối chiếu |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `EX-01` | `PoC P2` | `...` | Burst `...` msgs, drain trong `...`s, `OOMKilled=false` | Drain sạch, không OOM | `...` | `-` | TV4 + TV1 |
| `EX-02` | `PoC P3` | `...` | `SIGKILL` lúc `...`, trùng PG=`0`, trùng Silver=`0` | 0 trùng, phục hồi checkpoint | `...` | `-` | TV4 + TV1 |
| `EX-03` | `PoC P4` | `...` | Latency $p_{50}=...$, $p_{95}=...$, $p_{99}=...$ (< 5s), late 10–90s ok, 96h ok, fail-safe > 60s `OFF` | $p_{95} < 5\text{s}$ + đạt 12/12 ca `test_matrix_p4` | `...` | `-` | TV4 + TV1 |

- **Mẫu Bug Report (khi có ca `FAIL`)**: `Bug ID` | `Severity (Blocker/Major/Minor)` | `Case ID` | `Bước tái hiện` | `Kết quả thực tế` | `Kết quả mong đợi` | `Owner xử lý (TV1/TV2/TV3)` | `Trạng thái re-test`.
