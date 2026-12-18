# Phiếu Nhiệm vụ Sprint 2 — TV3 (`@BachVy`): Simulator 5 Chế độ P2–P4 & Batch ML Walk-Forward

- **Người nhận việc**: TV3 (`@BachVy`)
- **Mục tiêu Sprint 2**: Nâng cấp `v4/src/simulator/kafka_telemetry_sim.py` hỗ trợ đủ **5 chế độ tải/tiêm lỗi** phục vụ PoC P2–P4 trên Host của TV1, đồng thời hoàn thiện khung đánh giá mô hình **ML Walk-Forward Baseline (`Persistence` vs. `Ridge`)** trên dữ liệu ERA5-Land An Giang – Đồng Tháp trong `v4/src/ml_batch/`.
- **Nhánh làm việc**: `feat/s2-tv3-sim-ml` (tách từ `feat/v4-lean-lakehouse`).

---

## 0. Checklist chuyển giao mượt mà từ Sprint 1 → Sprint 2 (BẮT BUỘC LÀM TRƯỚC)

Thực hiện đúng 3 bước sau trước khi sửa code Sprint 2:

1. **Dọn nhánh Sprint 1 & đồng bộ mốc mới nhất (`399c803` / sau tag `s1-poc-p1-verified`):**
   - Kiểm tra trạng thái làm việc:
     ```bash
     git status
     ```
     *(Nếu còn thay đổi nháp từ Sprint 1, cất hoặc dọn sạch để working tree sạch trước khi chuyển nhánh.)*
   - Đồng bộ `feat/v4-lean-lakehouse` mới nhất từ `origin`:
     ```bash
     git fetch origin --prune && git checkout feat/v4-lean-lakehouse && git pull --ff-only origin feat/v4-lean-lakehouse
     ```
   - Xóa nhánh Sprint 1 cũ đã merge (`feat/s1-tv3-sim-ml`) để tránh commit nhầm code Sprint 2 vào nhánh cũ:
     ```bash
     git branch -d feat/s1-tv3-sim-ml
     ```
   - Tách nhánh mới cho Sprint 2:
     ```bash
     git checkout -b feat/s2-tv3-sim-ml
     ```

2. **Chạy baseline tests trước khi sửa code (bắt buộc Python 3.11):**
   ```bash
   python3 --version
   pytest -q v4/tests/ --ignore=v4/tests/poc
   ```
   *(Phải **PASS 100%** trước khi bắt đầu code.)*

3. **Lưu ý CỨNG về dữ liệu ERA5-Land:**
   - **Dùng thẳng tập Parquet An Giang – Đồng Tháp hiện có** (`data/processed/{train,val,test}.parquet`) thông qua `v4/src/ml_batch/era5_angiang_loader.py` cho khung walk-forward ML (`Persistence` vs. `Ridge`).
   - **KHÔNG** chạy lại crawler Copernicus CDS để tải dữ liệu sang Bến Tre – Trà Vinh.
   - **TUYỆT ĐỐI KHÔNG** commit tệp `.nc`, `.parquet`, `.joblib`, hoặc `.env` vào Git (CI `.github/workflows/v4-ci.yml` sẽ tự động chặn PR nếu vi phạm).

---

## 1. Phạm vi CODEOWNERS (Được phép vs. Cấm sửa)

- **Được phép sửa**:
  - `v4/configs/stations_500.yaml`
  - `v4/src/simulator/*` (`kafka_telemetry_sim.py` và module bổ trợ nếu cần)
  - `v4/src/ml_batch/*` (`era5_angiang_loader.py`, `fao56_et0.py`, `metrics.py`, và script/module walk-forward ML mới)
  - `v4/requirements-ml.txt`, `v4/Dockerfile.ml`
  - `v4/tests/fixtures/*`
  - `v4/tests/unit/*` *(unit tests cho simulator 5 chế độ và ML walk-forward)*
- **Cấm sửa**:
  - `v4/src/streaming/*`, `v4/configs/schemas/*`, `v4/configs/v4_contract.yaml`, `v4/configs/agronomic_angiang_dongthap.yaml` (TV1/TV2).
  - `.github/*`, `v4/docker-compose.yml`, `v4/sql/*`, `v4/tests/poc/*` (TV1).
  - `v4/docs/*` (TV1 & TV5) và toàn bộ mã nguồn/dữ liệu V1–V3 ngoài `v4/`.

---

## 2. Đặc tả I-O-V (Input – Output – Verification)

### 2.1. INPUT
1. **Simulator hiện tại**: `v4/src/simulator/kafka_telemetry_sim.py` (đang có `--stations`, `--rate`, `--duration`, `--dry-run`, `--output`, `--bootstrap-servers`, `--topic`, `--extreme-ec-prob`, `--late-prob`, `--invalid-prob`, `--seed`).
2. **ML hiện tại**: `v4/src/ml_batch/era5_angiang_loader.py`, `fao56_et0.py`, `metrics.py`.
3. **Kịch bản kiểm thử từ TV4**: `v4/docs/sprint2/test_matrix_p4.md` và `test_plan_p2_p3_dlq.md` (các ca biên về độ mặn, trễ 10–90s, lỗi biên clock `[-24h, +5s]`, và nghỉ 96h).

### 2.2. OUTPUT bắt buộc

#### A. Nâng cấp `v4/src/simulator/kafka_telemetry_sim.py` đủ 5 chế độ P2–P4
Bổ sung cờ CLI rõ ràng (ví dụ `--mode` hoặc các cờ chuyên biệt tương thích ngược với các cờ cũ) để TV1 có thể chạy thẳng trong PoC P2–P4:
1. **Chế độ 1 — `burst` (PoC P2: Burst 60.000–100.000+ bản tin):**
   - Hỗ trợ phát tốc độ cao (hoặc tổng số bản ghi `--total-messages` / `--burst-count` từ `60000` đến `100000+` không bị `time.sleep` ghìm tốc độ khi `rate` cao), batching `confluent-kafka` (`linger.ms`, `batch.size`, `producer.poll(0)` định kỳ, `flush()` an toàn) để tạo lag thật trên Kafka `sensor_data` (4 partitions) phục vụ đo drain lag.
2. **Chế độ 2 — `tidal_salinity` (PoC P4: Chu kỳ triều bán nhật ~12,42h + đột biến xâm nhập mặn):**
   - Mô phỏng dao động `EC_w` theo chu kỳ triều bán nhật **~12,42 giờ** kết hợp các đợt xung xâm nhập mặn (`EC_w >= 3.0 dS/m` kích hoạt `SALINITY_LOCKOUT` và `ec_e_72h`) trên nhóm trạm vùng rủi ro mặn cao (`HIGH` trong `stations_500.yaml`).
3. **Chế độ 3 — `late_events` (PoC P4: Bản tin trễ 10–90s):**
   - Tiêm có kiểm soát các bản tin có `raw_event_time` trễ **10–90 giây** xen kẽ với bản tin đúng giờ (kể cả trong giai đoạn đang đếm `k_on`/`k_off`) để kiểm chứng Q1 bỏ qua cập nhật state mà không reset bộ đếm.
4. **Chế độ 4 — `boundary_faults` (PoC P2/DLQ: Lỗi biên đồng hồ `[-24h, +5s]` & lỗi schema):**
   - Tiêm đầy đủ các nhóm lỗi khớp `contract_validator.py` & bảng kiểm thử TV4:
     - Vượt biên tương lai `> +5s` (ví dụ `+10s`, lỗi đồng hồ / `OUT_OF_BOUNDS_TIMESTAMP`).
     - Quá cũ `< -24h` (ví dụ `-25h` / `-30h`, `OUT_OF_BOUNDS_TIMESTAMP`).
     - Thiếu trường bắt buộc (`MISSING_REQUIRED_FIELDS`), sai kiểu / ngoài miền vật lý (`EC_w < 0` hoặc `VWC > 1.0`, `SCHEMA_VALIDATION_FAILED`), `cell_id` ngoài `CELL_000`–`CELL_041` (`UNKNOWN_CELL_ID`), `event_uuid` không hợp lệ (`INVALID_EVENT_UUID`), JSON gãy (`MALFORMED_JSON`).
     - Hỗ trợ ca trùng `event_uuid` để test idempotency P3 / dedup Q3.
5. **Chế độ 5 — `silence_gap_96h` (PoC P4: Khoảng lặng 96 giờ):**
   - Phát chuỗi sự kiện có bước nhảy thời gian giả lập (**96 giờ** im lặng giữa hai cụm timestamp hợp lệ trong một phiên `--dry-run` / replay hoặc timestamp offset cấu hình được) để kiểm chứng Q1/state machine xóa sạch 72 ô ring buffer cũ và view PostgreSQL `valve_command` chuyển fail-safe `'OFF'` khi quá 60s.

*(Ghi chú: Giữ nguyên tương thích CLI cũ `--rate`, `--duration`, `--dry-run`, `--output` để `test_simulator_dryrun.py` hiện có không bị gãy.)*

#### B. Khung ML Walk-Forward Baseline (`Persistence` vs. `Ridge`) trong `v4/src/ml_batch/`
1. Tạo mô-đun/script chạy khung đánh giá **walk-forward** trên dữ liệu Parquet An Giang – Đồng Tháp (nạp qua `era5_angiang_loader.py` + `fao56_et0.py` + `metrics.py`):
   - **Baseline 1 (`Persistence`)**: dự báo giữ nguyên giá trị bước trước ($t \rightarrow t+h$).
   - **Baseline 2 (`Ridge` Regression)**: dùng `scikit-learn` (`Ridge`) dự báo độ ẩm đất (`swvl1`, hoặc bộ `swvl1..3` theo thiết kế V4), đánh giá bằng `rmse`, `mae`, `nse`, `r2_score` và `water_balance_residual` ($E_{wb}$) từ `metrics.py`.
   - Hỗ trợ chế độ chạy với **dữ liệu tổng hợp (synthetic DataFrame)** trong unit test / `--dry-run` (vì CI GitHub Runner không có `data/processed/*.parquet`), và chế độ chạy thật trên `data/processed/` tại máy TV3 / Host.
   - Nếu xuất file dự báo mẫu phục vụ Q1 (`forecasts/date=YYYY-MM-DD.json`), phải đặt tên khóa ngày theo **UTC+7**, ghi nguyên tử qua `.tmp` + `os.replace()`, không negative-cache, và **không** commit file `.parquet` / `.joblib`.
2. Thêm unit tests trong `v4/tests/unit/`:
   - Kiểm thử cả **5 chế độ** của simulator ở chế độ `--dry-run` (validate JSON hợp lệ theo `telemetry.v4.json`, bản tin lỗi đúng loại mong đợi, chu kỳ bán nhật 12.42h, gap 96h, tốc độ sinh burst).
   - Kiểm thử khung walk-forward ML (`Persistence` vs. `Ridge`) trên fixture/synthetic data chạy sạch trên Python 3.11 không phụ thuộc file Parquet ngoài repo.

### 2.3. VERIFICATION (Cổng nghiệm thu Gate 2B cho TV3)
1. `ruff check --select E9,F63,F7,F82 v4/src v4/tests` → exit code `0`.
2. `pytest -q v4/tests/ --ignore=v4/tests/poc` → **100% PASS, 0 skipped**.
3. Dry-run xác nhận cả 5 chế độ simulator (`burst`, `tidal_salinity`, `late_events`, `boundary_faults`, `silence_gap_96h`) chạy thành công không lỗi.
4. `git status` & `git diff --name-only origin/feat/v4-lean-lakehouse...HEAD` → **không** có file `.parquet`, `.nc`, `.joblib`, `.env`; mọi thay đổi nằm gọn trong phạm vi CODEOWNERS của `@BachVy`.
5. Mở PR về `feat/v4-lean-lakehouse`, xác nhận CI xanh và báo TV1 (`@huavinhkhang0405`) review.
