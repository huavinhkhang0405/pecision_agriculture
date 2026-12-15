# Phiếu Nhiệm vụ & Cổng Nghiệm thu I-O-V — TV3 (Simulator 500 Trạm An Giang–Đồng Tháp & Batch ML Foundation)

- **Vai trò**: Core Dev 3 (`Telemetry Simulator & Batch ML Foundation`)
- **Mục tiêu Sprint 1**: Chốt lưới 500 trạm bơm ảo trên đúng `42` ô thí điểm An Giang – Đồng Tháp + fixtures mẫu ở mốc T+2h (**Gate 1A**), nâng cấp Simulator khớp 100% `telemetry.v4.json` kèm kịch bản `EC_w` cực đoan, và đóng gói bộ kế thừa FAO-56 ET0 / Metrics / nạp Parquet ERA5-Land An Giang – Đồng Tháp (`2018–2025`) có sẵn (**Gate 1B**).

---

## 1. Phạm vi & Nhánh Git

- **Nhánh làm việc**: `feat/s1-tv3-sim-ml` (tạo từ `feat/v4-lean-lakehouse`, mở PR về `feat/v4-lean-lakehouse`).
- **Thư mục / Tệp ĐƯỢC PHÉP sửa**:
  - `v4/configs/stations_500.yaml`
  - `v4/tests/fixtures/sample_telemetry.jsonl`, `v4/tests/fixtures/forecasts/date=YYYY-MM-DD.json` *(dùng ngày UTC+7 thực tế hoặc ngày mẫu hợp đồng)*
  - `v4/src/simulator/kafka_telemetry_sim.py`
  - `v4/src/ml_batch/fao56_et0.py`, `v4/src/ml_batch/metrics.py`, `v4/src/ml_batch/era5_angiang_loader.py`
  - `v4/requirements-ml.txt`, `v4/Dockerfile.ml`
  - `v4/tests/unit/test_fao56_metrics.py`, `v4/tests/unit/test_simulator_dryrun.py`
- **Tệp CẤM sửa**:
  - Toàn bộ tệp V1–V3 ngoài `v4/` (`src/`, `configs/`, `tests/`, `data/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`).
  - `.github/*`, `v4/docker-compose.yml`, `v4/sql/*`, `v4/configs/schemas/*`, `v4/src/streaming/*`.

---

## 2. INPUT Bắt buộc (Đầu vào & Kế thừa từ V1–V3)

### 2.1. Bảng Kế thừa & Nâng cấp từ V1–V3 (An Giang – Đồng Tháp)

| Tệp nguồn V1–V3 | Đích trong `v4/` | Điểm cần chỉnh sửa cụ thể |
| --- | --- | --- |
| `configs/deployment_cells.yaml` | `v4/configs/stations_500.yaml` | Kế thừa nguyên danh sách **`42` ô thí điểm** (`CELL_000`–`CELL_041`: `27` An Giang + `15` Đồng Tháp, `research_cell_id: 0..41`, tọa độ `10.70°N–11.00°N`, `104.70°E–105.80°E`); phân bổ **500 trạm bơm ảo** (`STN_001`–`STN_500`) gắn vào đúng `cell_id` của `42` ô này (mỗi ô ~11–12 trạm). |
| `src/simulation/iot_telemetry_generator.py` | `v4/src/simulator/kafka_telemetry_sim.py` | Sửa triệt để lỗi lệch schema ở V1 (`timestamp`, `air_temperature`, `cell_id` dạng integer); xuất đúng payload `telemetry.v4.json` (`cell_id` chuỗi `CELL_xxx`, `station_id`, `event_uuid`, `raw_event_time`, `EC_w`, `VWC`, `rain_flag`); bổ sung `confluent-kafka==2.5.3` producer (bên cạnh `--dry-run` xuất stdout/JSONL) và kịch bản biến động `EC_w` cực đoan + tiêm bản tin trễ `10–90s` / lỗi biên. |
| `src/features/build_features.py` (`calculate_fao56_et0`) | `v4/src/ml_batch/fao56_et0.py` | **Kế thừa trực tiếp**: copy nguyên hàm `calculate_fao56_et0(df, default_u2=1.8, albedo=0.23)` và kiểm thử giữ nguyên công thức vật lý FAO-56 Penman-Monteith. |
| `src/evaluation/metrics.py` | `v4/src/ml_batch/metrics.py` | **Kế thừa trực tiếp**: copy nguyên các hàm `rmse`, `mae`, `nse`, `r2_score`, `water_balance_residual`, `compute_metrics_df`. |
| `data/processed/train.parquet` (109 MB), `val.parquet` (25 MB), `test.parquet` (47 MB), `features_metadata.json`, `scaler_params.json` | `v4/src/ml_batch/era5_angiang_loader.py` | **KHÔNG tải lại ERA5-Land** và không copy file `.parquet` vào `v4/`; viết loader đọc theo đường dẫn cấu hình tới tập Parquet An Giang – Đồng Tháp (`2018–2025`, `116` ô đất liền, `10.10°N–11.00°N`, `104.70°E–105.80°E`) kèm kiểm tra schema cột. |

### 2.2. Hợp đồng/Fixture nhận ở mốc Gate 1A & Môi trường máy cá nhân
- **Từ TV1 & TV2 (Gate 1A)**: `.github/workflows/v4-ci.yml`, `v4/configs/schemas/telemetry.v4.json`, `v4/configs/v4_contract.yaml`.
- **Môi trường máy cá nhân TV3**: Chỉ cần **Python 3.11 + `pytest` + `pandas==2.2.3` + `pyarrow==16.1.0` + `numpy==1.26.4` + `pyyaml==6.0.2` + `jsonschema==4.23.0`** (không cần cài Spark hay dựng cụm Docker trên máy cá nhân; không cần chạy Kafka thật khi dùng `--dry-run`).

---

## 3. OUTPUT Bắt buộc (Sản phẩm bàn giao)

### Mốc Gate 1A (T+0h–T+2h)
1. **`v4/configs/stations_500.yaml`**:
   - Khai báo đủ `500` trạm bơm ảo (`station_id`: `STN_001`..`STN_500`), mỗi trạm liên kết `cell_id` hợp lệ trong `CELL_000`–`CELL_041` (`27` ô An Giang, `15` ô Đồng Tháp), kèm `province`, `latitude`, `longitude`, `salinity_risk_tier`.
2. **`v4/tests/fixtures/sample_telemetry.jsonl`**:
   - ~`1.000` dòng JSONL phục vụ unit test & smoke test của TV2/TV1, bao gồm đủ 4 nhóm: bản tin chuẩn theo `telemetry.v4.json`, bản tin trễ `10–90s`, bản tin vượt biên `[-24h, +5s]`, và bản tin sai schema (`EC_w` âm, thiếu trường, sai định dạng `cell_id`).
3. **`v4/tests/fixtures/forecasts/date=YYYY-MM-DD.json`**:
   - Mock JSON dự báo chuẩn múi giờ **UTC+7**, có đủ trường `forecast_version`, `date_utc7`, `generated_at_utc7`, và map `cells` đủ **42 `cell_id` (`CELL_000`–`CELL_041`)** vùng An Giang – Đồng Tháp -> `{ "theta_hat": <float>, "quantile_level": <float> }`.

### Mốc Gate 1B (Trước Sáng T5 PR Freeze)
4. **`v4/src/simulator/kafka_telemetry_sim.py`**:
   - Đọc `v4/configs/stations_500.yaml`, sinh telemetry ở tốc độ mục tiêu `50 msg/s` (mỗi trạm ~10s/bản tin) hoặc theo `--rate` / `--duration`.
   - Hỗ trợ `--dry-run` (không cần Kafka broker, xuất JSONL/kiểm tra khớp `telemetry.v4.json`) và chế độ Kafka Producer (`confluent-kafka==2.5.3` tới `kafka:29092` hoặc `localhost:9092`).
   - Hỗ trợ kịch bản biến động `EC_w` cực đoan, `rain_flag`, và tiêm tỷ lệ nhỏ bản tin trễ/lỗi để test đường nóng + DLQ.
5. **`v4/src/ml_batch/fao56_et0.py`** & **`v4/src/ml_batch/metrics.py`**:
   - Bản sao sạch, chuẩn Python 3.11 kế thừa từ `src/features/build_features.py` và `src/evaluation/metrics.py` (có docstring rõ nguồn gốc kế thừa).
6. **`v4/src/ml_batch/era5_angiang_loader.py`**:
   - Tiện ích nạp tập Parquet ERA5-Land An Giang – Đồng Tháp (`train.parquet`, `val.parquet`, `test.parquet`) từ thư mục dữ liệu cấu hình (mặc định trỏ `data/processed/`), lọc theo `42` ô thí điểm hoặc `116` ô nghiên cứu, không phụ thuộc mạng CDS API.
7. **`v4/requirements-ml.txt`** & **`v4/Dockerfile.ml`**:
   - `Dockerfile.ml` dùng base `python:3.11-slim`, ghim phiên bản `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `scikit-learn`, `pyyaml==6.0.2`, tách biệt hoàn toàn với `Dockerfile.spark`.
8. **Unit tests độc lập**:
   - `v4/tests/unit/test_fao56_metrics.py`: kiểm chứng `calculate_fao56_et0` và các hàm `metrics.py` trên dữ liệu tổng hợp (khớp giá trị tham chiếu).
   - `v4/tests/unit/test_simulator_dryrun.py`: chạy simulator `--dry-run`, validate 100% bản tin chuẩn sinh ra khớp `v4/configs/schemas/telemetry.v4.json`, đủ `cell_id` trong tập `42` ô An Giang – Đồng Tháp, `event_uuid` duy nhất không chứa payload hash.

---

## 4. Cổng Nghiệm thu 3 Lớp (Chỉ PASS khi đạt 100%)

### Lớp 1 — GitHub Actions CI (`v4-ci.yml`)
- `ruff check --select E9,F63,F7,F82 v4/src v4/tests` -> exit code `0`.
- Validate YAML/JSON cho `stations_500.yaml`, `sample_telemetry.jsonl`, `forecasts/date=YYYY-MM-DD.json` -> exit code `0`.
- `pytest v4/tests/unit/test_fao56_metrics.py v4/tests/unit/test_simulator_dryrun.py` trên **Python 3.11** -> **100% PASS, 0 skipped**.

### Lớp 2 — Checklist Review Logic của TV1 (chỉ chạy sau khi CI XANH)
1. **Đúng vùng An Giang – Đồng Tháp**: `stations_500.yaml` có đủ `500` trạm map 100% vào `CELL_000`–`CELL_041` (`27` An Giang + `15` Đồng Tháp); mock forecast JSON có đủ `42` `cell_id` của vùng này, **không** dùng dữ liệu Bến Tre – Trà Vinh và không có logic tải lại CDS ERA5-Land.
2. **Chuẩn UTC+7 & Cấu trúc Forecast JSON**: Có `forecast_version`, `date_utc7`, không dùng timestamp UTC làm ngày dự báo.
3. **Khớp Schema `telemetry.v4.json`**: `kafka_telemetry_sim.py` không còn các field cũ (`air_temperature`, `timestamp`, integer `cell_id`); `event_uuid` sinh theo UUID độc lập (không băm payload).
4. **Kế thừa nguyên vẹn công thức**: `fao56_et0.py` và `metrics.py` không sai lệch hằng số vật lý/công thức so với V1–V3.

### Lớp 3 — Host Integration (Gate 1C trên máy TV1)
- Trên máy Host TV1, chạy `kafka_telemetry_sim.py` ở chế độ phát `50 msg/s` vào Kafka (`kafka:29092` / `localhost:9092`):
  - Topic `sensor_data` (4 partitions) nhận đủ lưu lượng `~50 msg/s` không nghẽn producer.
  - Q1/Q2/Q3 đọc và xử lý trơn tru payload từ simulator mà không phát sinh lỗi parse do sai kiểu dữ liệu.

### Điều kiện Loại trực tiếp (Auto-Reject PR)
- Commit file `.parquet`, `.nc`, `.joblib`, `.env` vào repo hoặc vào `v4/`.
- CI `v4-ci.yml` đỏ hoặc thiếu `test_fao56_metrics.py` / `test_simulator_dryrun.py`.
- Đổi vùng sang Bến Tre – Trà Vinh hoặc thêm script tải lại ERA5-Land.
- Mock forecast thiếu `date_utc7` / `forecast_version` hoặc thiếu `cell_id` trong 42 ô An Giang – Đồng Tháp.
