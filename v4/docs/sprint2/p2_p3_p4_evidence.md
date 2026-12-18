# Báo cáo Bằng chứng Kiểm chứng PoC P2, P3 & P4 (Sprint 2 — Gate 2C)

Tài liệu tổng hợp bằng chứng kiểm chứng thực đo cho các cổng PoC P2, P3 và P4 của Sprint 2 (Gate 2C), phục vụ đóng Sprint 2 và làm đầu vào cho Chương 4 báo cáo cuối kỳ.

## Mốc kiểm chứng & Môi trường thử nghiệm

- **Nhánh nguồn:** `feat/v4-lean-lakehouse`
- **Commit kiểm chứng:** `5500bad` (bao gồm các bản vá hiệu năng PR #24 `8293e96` và PR #25 `5500bad`)
- **Tag mục tiêu:** `s2-poc-p2-p4-verified`
- **Người thực hiện:** TV1 (`@huavinhkhang0405`, Tech Lead)
- **Thời điểm thực đo (UTC):** `2026-12-18`
- **Cấu hình máy Host & cụm Docker:**
  - `WSL2 6.3 GiB RAM` (`.wslconfig`: `memory=6656MB`), `1.0 GiB Swap`, 4 vCPU, `sparseVhd=true`
  - Cụm Docker Compose V4.0 Lean Edition (`7` container dịch vụ chính: `v4-kafka`, `v4-spark-master`, `v4-spark-driver`, `v4-spark-worker-1`, `v4-spark-worker-2`, `v4-postgres`, `v4-grafana` + `2` container khởi tạo `v4-lakehouse-init`, `v4-kafka-init`)
  - Dung lượng đĩa Host (`/mnt/c`): trống `16.195 GB / 455.904 GB` (đạt ngưỡng tối thiểu `>= 10.0 GB`)
- **Kết quả tổng quan:**
  - **PoC Suite:** **`3/3` PoC PASS** (`P2`, `P3`, `P4` Parts A–E = **100% GREEN**)
  - **Unit Tests:** **`43/43` PASS** (`PYTHONPATH=. pytest -q v4/tests/ --ignore=v4/tests/poc`, exit code `0`)
  - **Độ ổn định container:** **`OOMKilled=false` trên `7/7` container**, `restart_count=0` ở trạng thái vận hành bình thường

| Cổng PoC | Run ID / Mốc (UTC) | Ngưỡng nghiệm thu | Kết quả thực đo | Trạng thái |
| :--- | :--- | :--- | :--- | :---: |
| **PoC P2** (`p2_burst_lag`) | `poc_p2_1797559243` (`02:04:25Z`) | Xả `60,000+` msgs về `lag=0` `< 300s`; RAM Worker `< 85%`; `OOMKilled=false` | `60,850` msgs (`pg_rows_added=60,850`); xả `10,150 -> 100 -> 0` trong `49.685s`; Peak RAM Worker `66.76%` / `71.42%`; `OOMKilled=false` | **PASS** |
| **PoC P3** (`p3_sigkill`) | `poc_p3_1797561351` (`02:36:15Z`) | `SIGKILL v4-spark-worker-1` giữa luồng; `0` mất/trùng; đúng thời lượng `ON`; `OOMKilled=false` | Kill `02:35:56.068Z`, restart `02:36:04.388Z` (~`8.32s`); `100/100` UUID duy nhất (`0` thiếu, `0` trùng); `1000/1000s` & `980/980s`; `OOMKilled=false` | **PASS** |
| **PoC P4 — Part A** (Latency) | `poc_p4_a_1797571053` & `pytest` | `50 msg/s` steady-state (`1,250` mẫu); `p95 < 5,000 ms` | Suite JSON: `p50=1,158.97 ms`, `p95=1,880.66 ms` (`1880.656 ms`), `p99=2,167.40 ms`<br>Pytest: `p50=1,670.66 ms`, `p95=2,937.36 ms` (`2937.355 ms`), `p99=3,206.05 ms` | **PASS** |
| **PoC P4 — Part B** (Late Events) | `poc_p4_b_1797571089` (`STN_491`) | Bỏ qua bản tin trễ `10–90s`, không reset `k_off`, mẫu ẩm thứ 6 tắt van | `-30s` & `-70s` gắn `IGNORED_LATE_EVENT`, giữ `ON`; mẫu ẩm thứ 6 chuyển `OFF` (`DEBOUNCE_OFF`) | **PASS** |
| **PoC P4 — Part C** (72h/96h) | `STN_RING_72H` / `STN_492` | Trượt hết hạn giờ 73; reset sạch khi mất tín hiệu `> 96h`; live `dt` hữu hạn | `ec_after_initial=4.0`, `ec_after_73h=1.0`, `ec_after_96h=1.2`, `ring_dt_cleared_to_zero_on_96h_gap=true`, live `ec_e_72h=0.9291` | **PASS** |
| **PoC P4 — Part D** (DLQ) | `poc_p4_d_1797571109` (`sensor_dlq`) | Q1 bỏ qua lỗi (`0` dòng PG); Q2 ghi duy nhất 1 lần sang `sensor_dlq` | `pg_fault_rows_count=0`; `sensor_dlq`: `4 -> 8` (`+4`), mỗi loại lỗi khớp `1` (`malformed=1`, `err_clock=1`, `stale_30h=1`, `bad_ec=1`) | **PASS** |
| **PoC P4 — Part E** (Fail-Safe) | `poc_p4_e_1797571155` (`STN_494`) | View `valve_command`: `<= 60s -> ON`, `> 60s -> OFF` (`is_failsafe_expired=true`) | Tươi (`4.44s`): `valve_command=ON` (`expired=false`); Quá hạn (`63.11s`): `valve_command=OFF` (`expired=true`) | **PASS** |

---

## 1. PoC P2 — Burst Backlog & Lag Drain (`p2_burst_lag`)

- **Run ID:** `poc_p2_1797559243`
- **Thời điểm hoàn tất (UTC):** `2026-12-18T02:04:25.115254+00:00`
- **Spark App ID:** `app-20261218015859-0000`
- **Topic kiểm thử:** `sensor_data` (`4` partition)

### 1.1. Lưu lượng bơm & Cơ chế xả đồng thời
- **Tổng tải bơm:** `60,000` bản tin burst (`burst_inject_duration_sec=167.234s`, tốc độ trung bình `~359 msg/s`) + `850` bản tin ổn định nền (`50.0 msg/s`) = **`60,850` (`60850`) bản tin**.
- **PostgreSQL `realtime_decisions`:** `pg_baseline_rows=0` → `pg_final_rows=60,850` (`pg_rows_added=60850`, `pg_progress_ticks=2`).
- **Xử lý song song trong lúc bơm:** Trong suốt `167.234s` pha bơm burst (`~359 msg/s`), luồng Q1 đã tiêu thụ đồng thời **`50,600` bản tin** ngay trong lúc bơm; khi pha bơm kết thúc với lượng lag tồn đọng còn lại là **`10,150` bản tin**, Q1 tiếp tục xả sạch toàn bộ lag về **`0`** chỉ trong **`49.685s`** (đạt sâu dưới ngưỡng `< 300s`).

### 1.2. Quỹ đạo xả Consumer Lag (`lag_time_series`)

| Thời điểm (UTC) | Thời gian trôi qua (`elapsed_sec`) | `total_lag` | Chi tiết theo Partition (`P0 / P1 / P2 / P3`) | `pg_total_rows` | RAM `worker-1` | RAM `worker-2` |
| :--- | :---: | :---: | :--- | :---: | :---: | :---: |
| `2026-12-18T02:03:46.880Z` | `0.0s` | `10,150` | `2586 / 2701 / 2169 / 2694` | `50,600` | `64.86%` | `68.18%` |
| `2026-12-18T02:04:12.782Z` | `17.39s` | `100` | `25 / 29 / 22 / 24` | `50,600` | `60.68%` | `71.42%` |
| `2026-12-18T02:04:24.377Z` | `43.43s` | `0` | `0 / 0 / 0 / 0` | `60,850` | `66.76%` | `71.14%` |

*(Ghi chú: Tổng thời gian xả lag `drain_duration_sec = 49.685s` tính đến chu kỳ xác nhận hoàn tất cuối cùng và đối chiếu PostgreSQL.)*

### 1.3. Đỉnh RAM cụm Container trong PoC P2 (`peak_ram_by_container`)

| Container | Peak Usage / Limit | Peak RAM % | Mốc ghi nhận (UTC) | Trạng thái ngưỡng |
| :--- | :--- | :---: | :--- | :---: |
| `v4-spark-worker-1` | `983.1MiB / 1.438GiB` | `66.76%` | `2026-12-18T02:04:21.053Z` | `< 85%` (PASS) |
| `v4-spark-worker-2` | `1.027GiB / 1.438GiB` | `71.42%` | `2026-12-18T02:03:55.641Z` | `< 85%` (PASS) |
| `v4-spark-driver` | `1.047GiB / 1.375GiB` | `76.15%` | `2026-12-18T02:03:55.641Z` | Ổn định |
| `v4-spark-master` | `234MiB / 320MiB` | `73.12%` | `2026-12-18T02:00:47.680Z` | Ổn định |
| `v4-kafka` | `434.8MiB / 768MiB` | `56.61%` | `2026-12-18T02:03:55.641Z` | Ổn định |
| `v4-grafana` | `96.09MiB / 256MiB` | `37.54%` | `2026-12-18T02:00:47.680Z` | Ổn định |
| `v4-postgres` | `52.1MiB / 448MiB` | `11.63%` | `2026-12-18T02:04:21.053Z` | Ổn định |

- **Assertions (`5/5 = true`):** `lag_drained_to_zero=true`, `drain_within_timeout=true`, `no_oom_killed=true`, `workers_ram_under_85_pct=true`, `q1_postgres_progressed=true`.

---

## 2. PoC P3 — Worker `SIGKILL` & Idempotency End-to-End (`p3_sigkill`)

- **Run ID:** `poc_p3_1797561351`
- **Thời điểm hoàn tất (UTC):** `2026-12-18T02:36:15.218735+00:00`
- **Đối tượng kiểm thử:** Container `v4-spark-worker-1`, trạm `STN_499` (`CELL_041`), `100` sự kiện (`step_seconds=10s`), topic `sensor_data`.

### 2.1. Dòng thời gian sự cố `SIGKILL` & Phục hồi cụm

| Mốc thời gian (UTC) | Sự kiện ghi nhận từ Docker & Spark Logs |
| :--- | :--- |
| `2026-12-18T02:34:51Z` | Driver khởi chạy ứng dụng **`app-20261218023451-0000`** (`V4-PrecisionAgri-Streaming`), `executor 0` và `executor 1` trực tuyến. |
| `2026-12-18T02:35:56.068Z` | Gửi tín hiệu **`SIGKILL`** cưỡng bức dừng `v4-spark-worker-1` giữa luồng (`sigkill_at_utc=2026-12-18T02:35:56.067992+00:00`); Driver ghi nhận mất `executor 1`. |
| `2026-12-18T02:36:04.388Z` | `v4-spark-worker-1` tự khởi động lại sau **`~8.32s`** (`restarted_at_utc=2026-12-18T02:36:04.388001+00:00`). |
| `2026-12-18T02:36:08Z` | Worker tái đăng ký với Spark Master và khởi chạy **`executor 2`** (`app-20261218023451-0000/2`), gia nhập lại cụm liên tục trên cùng Spark App ID **`app-20261218023451-0000`**. |

### 2.2. Kết quả Idempotency trên PostgreSQL (`realtime_decisions` & `station_current_status`)

- **Độ toàn vẹn bản ghi (`STN_499`):**
  - `expected_event_count`: `100`
  - `observed_total_rows`: **`100`**
  - `observed_unique_uuids`: **`100`**
  - `missing_uuids_count`: **`0`**
  - `duplicate_uuids_count`: **`0`**
- **Độ chính xác tích lũy thời lượng (State Machine Checkpoint Recovery):**
  - `observed_total_duration_sec` / `expected_total_duration_sec`: **`1000s / 1000s`** (`100` sự kiện × `10s`)
  - `observed_alert_duration_sec` / `expected_alert_duration_sec`: **`980s / 980s`** (`98` sự kiện `ON`, `2` sự kiện `OFF` trong pha debounce đầu)
- **Trạng thái hiện thời (`station_current_status`):** `station_id=STN_499`, `last_event_time=2026-12-18T02:35:46+00:00`, `decision=ON`, `valve_status=ON`.
- **Assertions (`8/8 = true`) & Container sau sự cố:** Tất cả `7/7` container ở trạng thái `running`, `oom_killed=false`, `exit_code=0`, `restart_count=0` (đối với Docker inspect sau phục hồi).

---

## 3. PoC P4 — Độ trễ ổn định, Bản tin trễ 10–90s, Vòng đệm 72h/96h, DLQ & Fail-Safe (`p4_latency_late_72h`)

- **Thời điểm hoàn tất (UTC):** `2026-12-18T05:20:17.180270+00:00`
- **Kết quả tổng hợp:** **`5/5` Parts PASS** (`passed: true`)

### 3.1. Part A — Độ trễ ổn định `50 msg/s` (`poc_p4_a_1797571053`)

- **Thiết lập đo:** Tốc độ ổn định `50.0 msg/s` trong `30.0s`, bỏ qua `270` bản tin warmup đầu phiên, thu thập **`1,250` mẫu đo** (`sampled_for_latency=1250`), ngưỡng nghiệm thu **`p95 < 5,000 ms`**.

| Lượt chạy kiểm chứng | Số mẫu (`count`) | `min (ms)` | `p50 (ms)` | `p95 (ms)` | `p99 (ms)` | `max (ms)` | `mean (ms)` | Ngưỡng `< 5,000 ms` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Suite JSON chính thức** (`p4_latency_late_72h_metrics.json`) | `1,250` | `492.051` | `1,158.97` (`1158.967`) | **`1,880.66`** (`1880.656`) | `2,167.40` (`2167.396`) | `2,167.396` | `1,206.753` | **PASS** |
| **Pytest runner** (`test_p4_latency_late_72h.py`) | `1,250` | `910.018` | `1,670.66` (`1670.662`) | **`2,937.36`** (`2937.355`) | `3,206.05` (`3206.054`) | `3206.054` | `1,730.511` | **PASS** |

### 3.2. Part B — Bản tin đến trễ ngoài thứ tự `10–90s` (`poc_p4_b_1797571089`, `STN_491`)
- Bơm 2 bản tin khô đến trễ **`-30s`** và **`-70s`** trong khi trạm `STN_491` đang ở trạng thái `ON` với bộ đếm tắt `k_off=4`.
- **Kết quả:** Cả 2 bản tin trễ được gắn mã **`IGNORED_LATE_EVENT`** (`late_reason_codes: ["IGNORED_LATE_EVENT", "IGNORED_LATE_EVENT"]`), giữ nguyên trạng thái **`ON`** (`late_events_preserved_on=true`), **0 lần reset oan `k_off`**. Bản tin ẩm thứ 6 hợp lệ tiếp theo chuyển van sang **`OFF`** với lý do **`DEBOUNCE_OFF`** (`sixth_wet_flipped_off=true`).

### 3.3. Part C — Vòng đệm trượt 72 giờ & Khoảng lặng 96 giờ (`STN_RING_72H` / `STN_492`)
- **Kết quả kiểm chứng lõi trạng thái và luồng Q1 thực tế:**
  - `ec_after_initial = 4.0` dS/m (`initial_salinity_recorded=true`)
  - Sau mốc 73 giờ (trượt hết hạn cửa sổ 72h): `ec_after_73h = 1.0` dS/m (`expired_after_73h=true`)
  - Sau khoảng lặng mất tín hiệu 96 giờ (`> 72h`): `ec_after_96h = 1.2` dS/m (`reset_after_96h_silence=true`), toàn bộ tích lũy `dt` trong mảng vòng 72 slot được xóa sạch về `0` trước khi nạp mẫu mới (`ring_dt_cleared_to_zero_on_96h_gap=true`)
  - Kiểm chứng live trên Q1 (`dt` được giới hạn trần `<= 60s`): `live_q1_ec_e_72h = 0.9291` (`live_q1_dt_cap_finite=true`).

### 3.4. Part D — Cách ly lỗi DLQ Single-Writer (`poc_p4_d_1797571109`, `sensor_dlq`)
- Tiêm 4 loại bản tin lỗi hợp đồng dữ liệu: `malformed` JSON, `err_clock` (`> +5s`), `stale_30h` (`< -24h`), và `bad_ec` (`EC_w = -0.5` ngoài miền vật lý).
- **Kết quả:**
  - **Q1 (Fast Path -> PostgreSQL):** `pg_fault_rows_count = 0` (`q1_skipped_all_faults_in_pg=true`).
  - **Q2 (Single DLQ Writer -> Kafka `sensor_dlq`):** số lượng bản ghi trên topic `sensor_dlq` tăng từ **`4 -> 8`** (`+4`), khớp chính xác **`1` bản ghi cho mỗi loại lỗi** (`malformed=1`, `err_clock=1`, `stale_30h=1`, `bad_ec=1`, `each_fault_written_exactly_once=true`).

### 3.5. Part E — Fail-Safe mất tín hiệu `> 60s -> OFF` (`poc_p4_e_1797571155`, `STN_494`)
- Kiểm chứng SQL view `valve_command` trên PostgreSQL đối với trạm `STN_494` đang ở trạng thái raw `ON` (`last_event_time=2026-12-18T05:19:14+00:00`):
  - **Mẫu còn hạn (`age_seconds = 4.437253s` ~ `4.44s`):** `raw_valve_status=ON`, `valve_command=ON`, `is_failsafe_expired=false`.
  - **Mẫu quá hạn `> 60s` (`age_seconds = 63.111515s` ~ `63.11s`):** `raw_valve_status=ON`, view tự động ép `valve_command=OFF`, `is_failsafe_expired=true`.

### 3.6. Snapshot tài nguyên & `OOMKilled` cụm Docker sau PoC P4

Ghi nhận từ `docker stats --no-stream` và `docker inspect` ngay sau khi hoàn tất toàn bộ PoC P4:

| Container | Status | `OOMKilled` | `ExitCode` | Mem Usage / Limit | Mem % | CPU % |
| :--- | :---: | :---: | :---: | :--- | :---: | :---: |
| `v4-kafka` | `running` | `false` | `0` | `376.2MiB / 768MiB` | `48.98%` | `1.60%` |
| `v4-spark-master` | `running` | `false` | `0` | `237.8MiB / 320MiB` | `74.30%` | `0.09%` |
| `v4-spark-driver` | `running` | `false` | `0` | `1.032GiB / 1.375GiB` | `75.03%` | `1.60%` |
| `v4-spark-worker-1` | `running` | `false` | `0` | `976.6MiB / 1.438GiB` | `66.34%` | `0.17%` |
| `v4-spark-worker-2` | `running` | `false` | `0` | `955.6MiB / 1.438GiB` | `64.92%` | `0.20%` |
| `v4-postgres` | `running` | `false` | `0` | `49.14MiB / 448MiB` | `10.97%` | `0.01%` |
| `v4-grafana` | `running` | `false` | `0` | `85.82MiB / 256MiB` | `33.52%` | `0.06%` |

---

## 4. Kết luận nghiệm thu Gate 2C

- Tất cả các chỉ số PoC P2, P3, P4 (Parts A–E), bộ kiểm thử đơn vị (`43/43 PASS`) và chỉ số tài nguyên cụm Docker (`7/7` container `OOMKilled=false`, Worker RAM `< 85%`) đều **đạt 100% tiêu chí Gate 2C** trên commit `5500bad`.
- Gói bằng chứng đã sẵn sàng để đưa vào **Chương 4** của báo cáo đồ án cuối kỳ và thực hiện gắn tag chính thức đóng Sprint 2: **`s2-poc-p2-p4-verified`**.
- Xác nhận toàn bộ số liệu khớp tuyệt đối với bộ dữ liệu kiểm chứng thực đo trên Host (`v4/data/poc_evidence/s2/`) và không chứa thông tin nhạy cảm từ `.env`.
