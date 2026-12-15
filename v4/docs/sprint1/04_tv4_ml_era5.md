# Phiếu Nhiệm vụ & Cổng Nghiệm thu Sprint 1 — TV4 (Batch ML & ERA5-Land)

- **Người phụ trách:** TV4
- **Nhánh làm việc:** `feat/s1-tv4-ml-era5` (tách từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`)

---

## 1. Phạm vi & Sở hữu Tệp (`CODEOWNERS`)

- **ĐƯỢC PHÉP tạo / chỉnh sửa:**
  - `v4/Dockerfile.ml`
  - `v4/requirements-ml.txt`
  - `v4/src/ml_batch/fao56_et0.py`
  - `v4/src/ml_batch/metrics.py`
  - `v4/src/ml_batch/era5_bentre_travinh.py`
  - `v4/tests/fixtures/forecasts/date=2026-12-15.json`
  - `v4/tests/unit/test_tv4_ml_core.py`
- **CẤM chỉnh sửa:**
  - Mọi tệp V1–V3 ngoài `v4/` (`crawl_era5_land.py`, `ERA5-Land/`, `src/features/build_features.py`, `src/evaluation/metrics.py`, `src/data/make_dataset.py`, `src/models/`).
  - Các tệp thuộc TV1, TV2, TV3, TV5.
  - Tuyệt đối không commit dữ liệu `.nc`, `.parquet`, `.joblib` hoặc khóa API `.cdsapirc`.

---

## 2. INPUT Bắt buộc

1. **Mã nguồn kế thừa từ V1–V3 (chỉ đọc để sao chép sạch / refactor):**
   - `src/features/build_features.py` (hàm `calculate_fao56_et0` — `REUSE_DIRECT`).
   - `src/evaluation/metrics.py` (hàm `rmse`, `mae`, `nse`, `r2_score`, `water_balance_residual` — `REUSE_DIRECT`).
   - `crawl_era5_land.py`, `ERA5-Land/merge_and_process.py`, `src/data/make_dataset.py` (tham khảo để `REFACTOR_FOR_V4`).
   - `docs/v4_audit/02_codebase_gap_analysis.md` (Mục 1 & 2.4).
2. **Hợp đồng Gate 1A từ TV2:** Quy ước `cell_id` của vùng Bến Tre – Trà Vinh.
3. **Môi trường máy cá nhân (KHÔNG cần Spark/Docker đầy đủ):**
   - Python **3.11** (`.venv_v4`) với `pytest`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `scikit-learn`, `pyyaml==6.0.2`.

---

## 3. OUTPUT Bắt buộc

### Giai đoạn A — Contract-First (Đẩy lên trước mốc T+2h để TV3 dùng)
1. **`v4/tests/fixtures/forecasts/date=2026-12-15.json`:**
   - File JSON dự báo mẫu theo múi giờ **UTC+7**, có cấu trúc bắt buộc:
     - `forecast_version` (chuỗi định danh phiên bản mô hình, ví dụ `"v4.0-mock-utc7"`)
     - `date_utc7` (`"2026-12-15"`)
     - `generated_at_utc7` (ISO-8601 kèm `+07:00`)
     - `cells`: bản đồ `cell_id -> {"theta_hat": <float trong [0, 1]>, "quantile_level": <float trong (0, 1)>}` khớp danh sách `cell_id` của TV2.

### Giai đoạn B — Hạ tầng ML & Lõi Khoa học Dữ liệu (Trước Gate 1B sáng T5)
2. **`v4/requirements-ml.txt`:** Thuần Python `3.11` + `scikit-learn` (`pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `scikit-learn`, `xarray`, `netCDF4`, `pyyaml==6.0.2`, `cdsapi`). **Cấm** đưa PyTorch, TensorFlow hay DL4J vào dependencies.
3. **`v4/Dockerfile.ml`:** Base `python:3.11-slim`, cài `requirements-ml.txt`, thiết lập `WORKDIR /app`.
4. **`v4/src/ml_batch/fao56_et0.py`:** Kế thừa chuẩn xác công thức `calculate_fao56_et0` từ `src/features/build_features.py` (Penman-Monteith với `t2m`, `d2m`, `ssrd`, đảm bảo `et0 >= 0`).
5. **`v4/src/ml_batch/metrics.py`:** Kế thừa sạch các hàm `rmse`, `mae`, `nse`, `r2_score`, `water_balance_residual` từ `src/evaluation/metrics.py`.
6. **`v4/src/ml_batch/era5_bentre_travinh.py`:**
   - Refactor cấu hình tải & xử lý ERA5-Land cho **Bến Tre – Trà Vinh**, dải năm **`2019–2024`**.
   - **Bỏ hoàn toàn** hardcode `era5land_angiang_*.nc`, bỏ `assert num_timestamps == 2922`, bỏ khoảng cách sông Tiền/sông Hậu của An Giang.
   - Bổ sung helper `write_forecast_json_atomic(output_dir, date_utc7, payload)` ghi ra file tạm `.tmp` trong cùng thư mục rồi gọi `os.replace()` để tránh race condition khi Q1 đọc song song.
7. **`v4/tests/unit/test_tv4_ml_core.py`:**
   - Kiểm chứng giá trị `calculate_fao56_et0` (so sánh chính xác công thức Penman-Monteith, kết quả `>= 0`).
   - Kiểm chứng `rmse`, `mae`, `nse`, `r2_score`, `water_balance_residual`.
   - Kiểm chứng `write_forecast_json_atomic` tạo đúng `date=YYYY-MM-DD.json` chuẩn UTC+7, không để sót file `.tmp`, và parse được `forecast_version`, `date_utc7`, `cells`.
   - Kiểm chứng config bounding box của `era5_bentre_travinh.py` nằm trong vùng Bến Tre – Trà Vinh (`2019–2024`), không chứa chuỗi `angiang` hay `2922`.

---

## 4. Cổng Nghiệm thu 3 Lớp (Acceptance Criteria)

### Lớp 1 — Kiểm tra Tự động trên GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src/ml_batch v4/tests/unit/test_tv4_ml_core.py` → exit code `0`.
- Validate JSON PASS cho `v4/tests/fixtures/forecasts/date=2026-12-15.json`.
- `pytest v4/tests/unit/test_tv4_ml_core.py` trên Python **3.11** → **100% PASS**, exit code `0`.
- Kiểm tra file rác PASS (`0` file `.nc`, `.parquet`, `.joblib`).

### Lớp 2 — Checklist Review Logic của TV1 (chỉ thực hiện khi CI đã XANH)
1. Fixture & exporter dùng chuẩn **UTC+7** (`date_utc7` kèm `+07:00`), tránh lệch ngày giữa `00:00–06:59` giờ Việt Nam với UTC.
2. Ghi file dự báo sử dụng `.tmp` cùng thư mục + `os.replace()` (atomic trên POSIX Shared Volume).
3. `era5_bentre_travinh.py` đã xóa triệt để `era5land_angiang_*.nc` và `assert num_timestamps == 2922`, bounding box & năm đúng `2019–2024` cho Bến Tre – Trà Vinh.
4. `requirements-ml.txt` và `Dockerfile.ml` dùng Python `3.11` và thuần `scikit-learn` (không kéo PyTorch/DL4J).
5. Công thức `fao56_et0.py` và `metrics.py` khớp 100% với baseline V1–V3.

### Lớp 3 — Kiểm chứng Tích hợp trên Host (Gate 1C)
- Mount `v4/tests/fixtures/forecasts/` vào `/data/lakehouse/forecasts/` trên Docker Host; `q1_fast_path.py` đọc được file `date=YYYY-MM-DD.json` và gắn đúng `forecast_version` vào bảng `realtime_decisions` / `station_current_status` mà không phát sinh `JSONDecodeError`.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- CI đỏ; thiếu `test_tv4_ml_core.py`; commit `.nc`/`.parquet`/`.cdsapirc`; dùng sai múi giờ UTC thay vì `UTC+7` cho ngày dự báo; vẫn còn hardcode `angiang` hoặc `2922`; thêm PyTorch vào `requirements-ml.txt`.
