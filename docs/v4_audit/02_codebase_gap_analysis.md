# Phase 2: Kiểm kê Mã nguồn & Bản đồ Chênh lệch V4.0 (Gap Analysis)

- **Ngày kiểm kê**: `2026-12-15` | **Chế độ**: Chỉ đọc (Read-only) | **Bối cảnh hạ tầng**: [`docs/v4_audit/01_hardware_env_audit.md`](./01_hardware_env_audit.md)
- **Tham chiếu mục tiêu**: `reports/De_xuat_do_an_v4.docx` (V4.0 Lean Edition — Dual-Path Lakehouse, Bến Tre – Trà Vinh, xâm nhập mặn bán nhật triều, Delta Lake 3.2, PySpark 1 App / 3 Queries + `maint`, `scikit-learn`, PostgreSQL 16, Grafana).
- **Ràng buộc môi trường từ Phase 1**: Trạng thái hiện tại là `BLOCKED_BY_DISK` (`6.75 GB` trống trên ổ `C:`) & `BLOCKED_BY_WSL_CONFIG` (`memory=4GB` nhỏ hơn trần cụm V4.0 `~5.10 GB`), xung đột cổng `5432` với `postgresql-x64-17`, và WSL2 đang cài Python `3.14.4`, Java `17.0.21.1`, Node `v22.16.0`.

---

## 0. Cấu trúc Cây thư mục Cấp 1–2 & Phân cụm Module

Kiểm kê cấu trúc thư mục hiện tại cho thấy mã nguồn đang phục vụ kiến trúc V1–V3 (vùng An Giang – Đồng Tháp, 42 ô thí điểm, JVM/DL4J + Node.js/SQLite), chia thành 5 nhóm module chính:

1. **Batch / ERA5-Land & ML**: `crawl_era5_land.py`, `ERA5-Land/`, `src/data/`, `src/features/`, `src/models/`, `src/evaluation/`, `data/`, `models/`, `notebooks/`, `reports/`, `build_notebook.py`.
2. **Simulator / Edge / Wokwi**: `src/simulation/`, `src/edge/`, `scripts/`, `firmware/`.
3. **Streaming / Kafka / Spark / JVM-DL4J**: `java-dl4j/`, `src/streaming/` (thư mục hiện **trống**), `configs/`.
4. **Web Decision Platform / GIS / SQLite / Sentinel**: `stitch_smart_irrigation_decision_platform/`, `run_all.py`, `run_all.{sh,bat}`, `run_pipeline.{sh,bat}`, `start_web.bat`.
5. **Docker / Build / Tests**: `docker-compose.lite.yml`, `requirements.txt`, `java-dl4j/pom.xml`, `stitch_smart_irrigation_decision_platform/package.json`, `tests/` (chưa có `Dockerfile` và chưa có thư mục `.github/` CI).

---

## 1. Bảng Kiểm kê Module Hiện có & Phân loại V4.0

| Module / Nhóm tài sản | Đường dẫn tệp cụ thể | Vai trò hiện tại (V1–V3) | Phân loại V4.0 | Lý do & Ghi chú kỹ thuật |
| --- | --- | --- | --- | --- |
| **FAO-56 ET0 & Metrics Core** | `src/features/build_features.py` (`calculate_fao56_et0`), `src/evaluation/metrics.py` | Tính bốc thoát hơi nước tham chiếu `ET0` Penman-Monteith và chỉ số `RMSE`, `MAE`, `NSE`, `R2`. | `REUSE_DIRECT` | Công thức vật lý FAO-56 và hàm đánh giá chuẩn, tái sử dụng trực tiếp cho pipeline batch Bến Tre – Trà Vinh. |
| **ERA5-Land Crawler & Preprocessor** | `crawl_era5_land.py`, `ERA5-Land/merge_and_process.py`, `src/data/make_dataset.py`, `configs/config.yaml` | Tải dữ liệu ERA5-Land qua CDS API vùng An Giang – Đồng Tháp (`[11.0, 104.7, 10.1, 105.8]`, `2018–2025`, 116 ô) và gộp thành NetCDF/Parquet. | `REFACTOR_FOR_V4` | Cần đổi bounding box sang Bến Tre – Trà Vinh, dải năm `2019–2024`, bỏ hardcode tên `era5land_angiang_*.nc` và `assert num_timestamps == 2922`. |
| **Feature Engineering & Batch scikit-learn ML** | `src/features/build_features.py`, `src/models/train_random_forest.py`, `src/models/persistence_baseline.py`, `src/evaluation/run_residual_suite.py` (nhánh `Ridge`) | Tạo lags/rolling, chia tĩnh `Train 2018–2022 / Val 2023 / Test 2024–2025`, huấn luyện `RandomForestRegressor`, `Ridge`, `Persistence`. | `REFACTOR_FOR_V4` | Cần thay tọa độ sông An Giang bằng đặc trưng ven biển Bến Tre – Trà Vinh, chuyển sang **walk-forward `2019–2023` + khóa test `2024`**, bỏ nhánh PyTorch và xuất dự báo JSON theo **UTC+7**. |
| **Data Contracts & Schemas** | `configs/schemas/telemetry.v1.json`, `configs/schemas/dlq_record.v1.json`, `configs/dlq_contract.yaml`, `configs/temporal_contract.yaml`, `configs/kafka_topics.yaml`, `configs/deployment_cells.yaml`, `configs/agronomic_profiles/rice_alluvial.yaml`, `configs/feature_contract.yaml`, `configs/state_contract.yaml` | Định nghĩa JSON Schema `telemetry.v1`, `dlq_record.v1`, watermark 4h UTC, topic Kafka, danh sách 42 ô An Giang/Đồng Tháp và ngưỡng ẩm đất lúa phù sa. | `REFACTOR_FOR_V4` | Thiếu trường độ mặn (`EC_w`), `rain_flag`, `raw_event_time` kẹp `[-24h, +5s]`, `LogAppendTime`, `event_uuid` (không payload hash), lưới trạm Bến Tre – Trà Vinh và ngưỡng mặn FAO-29 / TCVN 6773:2000. |
| **Telemetry Simulator & Edge Pacing** | `src/simulation/iot_telemetry_generator.py`, `src/simulation/fao56_water_balance.py`, `src/edge/edge_sensor_node.py`, `src/edge/clock_sync.py`, `src/edge/transport.py`, `scripts/run_pilot_network_sim.py` | Sinh telemetry FAO-56 đạt 500 EPS (`MonotonicPacer`, `BoundedEventQueue`), gửi qua MQTT/InMemory hoặc ghi file JSONL. | `REFACTOR_FOR_V4` | Chưa có Kafka Producer, chưa có mô hình mặn bán nhật triều, `rain_flag`, tiêm bản tin trễ `10–90s` và burst `60k–360k` tin. `iot_telemetry_generator.py` hiện còn lệch schema với `telemetry.v1.json`. |
| **Python Streaming Package (Empty)** | `src/streaming/` (hiện trống) | Chưa có mã nguồn Python streaming. | `REFACTOR_FOR_V4` | Nơi đặt 1 PySpark App V4.0 gồm 3 Streaming Queries (`Q1` Fast Path, `Q2` Bronze+DLQ, `Q3` Silver) và luồng `maint` (`spark.newSession()`). |
| **Docker Compose & Python Dependencies** | `docker-compose.lite.yml`, `requirements.txt` | `docker-compose.lite.yml` chỉ dựng 1 container `confluentinc/cp-kafka:7.5.0` (KRaft, `1024M`); `requirements.txt` chỉ có 12 gói EDA/NetCDF. | `REFACTOR_FOR_V4` | Thiếu Spark + Delta Lake 3.2 + Shared Volume, PostgreSQL 16, Grafana và `Dockerfile`; `requirements.txt` thiếu `scikit-learn`, `joblib`, `pyyaml`, `pyspark`, `delta-spark`, `kafka-python`/`confluent-kafka`, `psycopg2`/`psycopg`, `jsonschema`. |
| **Tests & Contract Verification** | `tests/verify_system_contracts.py`, `tests/verify_feature_lineage.py`, `tests/test_edge_node.py`, `tests/test_fault_injection_matrix.py`, `tests/benchmark_telemetry_generator.py`, `tests/test_true_feature_parity.py` | Kiểm định YAML contract, edge queue/pacing, fault-injection và benchmark simulator. | `REFACTOR_FOR_V4` | Khung kiểm thử tốt, cần cập nhật assertion sang hợp đồng V4.0 (kẹp timestamp `[-24h, +5s]`, duy nhất Q2 ghi DLQ, Debouncing `k_on=3/k_off=6`, proxy `EC_e` 72h, fail-safe `>60s -> OFF`). |
| **Web Decision Platform (Node.js + SQLite + GIS + Sentinel)** | `stitch_smart_irrigation_decision_platform/server.js`, `src/data/sqliteStore.js`, `src/data/fao56Engine.js`, `src/assistant/*`, `src/services/telegramService.js`, `public/`, `package.json` | Web dashboard Express (cổng `3000`), SSE, SQLite `irrigation.db`, bản đồ GIS 42 ô An Giang/Đồng Tháp, Sentinel Assistant và Telegram bot. | `OPTIONAL_HYBRID` | Không nằm trong lõi bắt buộc V4.0 (`PostgreSQL 16 + Grafana`). Xung đột trực tiếp cổng `3000` với Grafana; `/actuator/health/readiness/web` hiện mock tên `PostgreSQL` dù backend ghi SQLite. |
| **Wokwi ESP32 Firmware & Scripts** | `firmware/src/main.cpp`, `firmware/platformio.ini`, `firmware/wokwi.toml`, `firmware/diagram.json`, `scripts/verify_wokwi_stream.py`, `scripts/start_sensor.py` | Firmware ESP32 đọc DHT22 + VWC (Pin 32) gửi MQTT JSON. | `OPTIONAL_HYBRID` | Không có cảm biến độ mặn EC và không gánh được tải burst `60k–360k` tin của V4.0; chỉ giữ tham khảo nếu demo phần cứng bổ sung. |
| **Master Launcher & Utility Scripts** | `run_all.py`, `run_all.{sh,bat}`, `run_pipeline.{sh,bat}`, `start_web.bat` | Kịch bản khởi chạy 6 bước cho stack cũ (Node.js + 42 ô + Wokwi + DL4J). | `OPTIONAL_HYBRID` | Đang trỏ tới kiến trúc V1–V3; nếu dùng cho V4.0 cần viết launcher Docker Compose riêng. |
| **JVM / DL4J / PyTorch Deep Learning Stack** | `java-dl4j/pom.xml`, `java-dl4j/src/main/java/org/agri/precision/models/*`, `router/*`, `state/*`, `streaming/TemporalAggregator.java`, `streaming/InferenceForeachBatchSink.java`, `java-dl4j/src/test/*`, `src/models/train_single_lstm.py`, `models/*.pt`, `models/*dl4j*` | Huấn luyện PyTorch LSTM và suy luận trên Spark 3.5 + DL4J/ND4J (`1.0.0-M2.1`) qua cửa sổ 24h tĩnh ra `console`. | `DEPRECATE_OR_ARCHIVE` | Trái ngược định hướng V4.0 Lean Edition (thuần Python `scikit-learn`, Delta Lake 3.2, trần `< 5.5 GB RAM` & Đĩa); `java-dl4j` không có `delta-spark`, nặng RAM vì ND4J native và không có logic mặn/hysteresis. |

---

## 2. Phân tích Chênh lệch (Gap Analysis) theo 5 Trụ cột

### 2.1. Data Contract
- **Hiện trạng (As-Is)**:
  - `configs/schemas/telemetry.v1.json` chỉ có `temperature_c`, `humidity_pct`, `solar_mj_m2`, `rain_mm`, `event_time`, `event_id`, `cell_id` (`^CELL_[0-9]{3}$`), đặt `additionalProperties: false`.
  - `configs/temporal_contract.yaml` đặt `canonical_timezone: UTC`, tumbling window `24h`, watermark `4h`, chưa có cơ chế kẹp biên thời gian.
  - `configs/dlq_contract.yaml` và `configs/schemas/dlq_record.v1.json` định nghĩa topic `sensor-telemetry-dlq`, nhưng `cell_id` trong DLQ schema lại khai báo `["integer", "null"]` (mâu thuẫn với `string` ở `telemetry.v1.json`), và chưa quy định chỉ có 1 đầu mối duy nhất ghi DLQ.
  - **Lệch nội bộ phát hiện được**: `src/simulation/iot_telemetry_generator.py` (dòng 66–83) phát payload dùng `timestamp`, `air_temperature`, `air_humidity`, `soil_moisture_layer1..3`, `precipitation_rate`, `solar_radiation`, `cell_id` dạng integer — **không hợp lệ** với `telemetry.v1.json` (vốn khóa `additionalProperties: false`).
- **Mục tiêu V4.0 (To-Be)**:
  - Hợp đồng dữ liệu bổ sung độ mặn nước tưới (`EC_w`), độ ẩm đất (`VWC`), cờ mưa (`rain_flag`), định danh `event_uuid` **không chứa payload hash**, và cặp thời gian `raw_event_time` + `LogAppendTime`.
  - Quy tắc kẹp thời gian nghiêm ngặt: `raw_event_time` bị chặn trong `[-24h, +5s]` so với `LogAppendTime` của Kafka; vi phạm hoặc lỗi parse/schema được định tuyến qua **duy nhất 1 đầu mối là luồng Q2** để ghi DLQ.
  - Danh mục vùng & nông học chuyển sang **Bến Tre – Trà Vinh** với ngưỡng mặn chuẩn **FAO-29 & TCVN 6773:2000**.
- **Gap**: Cần thiết kế bộ schema V4 mới (tách biệt hoặc nâng version từ `v1`), đồng bộ kiểu dữ liệu `cell_id` giữa telemetry và DLQ, sửa triệt để độ lệch field của simulator, và bổ sung YAML ngưỡng mặn theo giai đoạn sinh trưởng lúa ven biển.

### 2.2. Ingestion / Simulator
- **Hiện trạng (As-Is)**:
  - `src/edge/edge_sensor_node.py` và `src/simulation/iot_telemetry_generator.py` đã đạt khả năng điều tốc 500 EPS (`MonotonicPacer`, `BoundedEventQueue` max 5000, `DROP_OLDEST`).
  - `src/simulation/fao56_water_balance.py` mô phỏng 3 tầng đất cho đất phù sa/phèn dựa trên Open-Meteo hoặc thông số mặc định.
  - Kênh vận chuyển hiện chỉ hỗ trợ `MqttTransport` (`localhost:1883`), `InMemoryTransport` hoặc xuất file `.jsonl`.
- **Mục tiêu V4.0 (To-Be)**:
  - Simulator đẩy trực tiếp vào Kafka (`bootstrap_servers: kafka:29092` / `localhost:9092`), mô phỏng **xâm nhập mặn theo chu kỳ bán nhật triều** (~12.42 giờ), cờ mưa `rain_flag`, tiêm bản tin đến trễ có kiểm soát (`10–90s`) và tạo tải **burst `60k–360k` bản tin** để kiểm chứng backpressure.
- **Gap**: Cần bổ sung `KafkaTransport` (batch producer có acks/linger), hàm sinh dao động mặn bán nhật triều ghép pha triều cường/kém theo vị trí trạm Bến Tre – Trà Vinh, kịch bản inject bản tin trễ (`10–90s`) / out-of-order / bản tin lỗi schema để test Q2 DLQ, và bộ đếm thông lượng/backpressure cho burst `60k–360k`.

### 2.3. Spark / Delta Streaming
- **Hiện trạng (As-Is)**:
  - `src/streaming/` hiện **trống hoàn toàn**.
  - Streaming hiện có nằm trong `java-dl4j/` (`TemporalAggregator.java`, `InferenceForeachBatchSink.java`), chạy Spark 3.5.0 với `TemporalAggregator` chỉ có 1 query đọc Kafka gom nhóm 24h xuất ra `console`, không có Delta Lake (`pom.xml` không có `delta-spark`), không có logic mặn, và gắn chặt với DL4J/ND4J.
- **Mục tiêu V4.0 (To-Be)**:
  - Kiến trúc **Dual-Path Lakehouse** trên **Delta Lake 3.2 + Shared Docker Volume** (tầng Bronze / Silver / Gold).
  - **1 Spark App duy nhất** vận hành 3 Streaming Queries song song:
    - **Q1 (Fast Path)**: Xử lý stateful theo từng trạm — Debouncing (`k_on=3`, `k_off=6`), Hysteresis, mảng vòng **72 ô giờ** tính proxy `EC_e` 72h + luật rửa mặn (kết hợp ngưỡng FAO-29 / TCVN 6773:2000 và `rain_flag`), ghi quyết định xuống PostgreSQL 16.
    - **Q2 (Bronze Ingest + DLQ)**: Ghi nguyên trạng dữ liệu vào Delta Bronze và là **đầu mối duy nhất** ghi các bản ghi vi phạm/kẹp thời gian vượt ngưỡng vào DLQ.
    - **Q3 (Silver)**: Làm sạch, chuẩn hóa và khử trùng dữ liệu từ Bronze sang Delta Silver theo `event_uuid`.
  - Luồng bảo trì **`maint`** chạy qua `spark.newSession()` để thực thi `OPTIMIZE` / `VACUUM` định kỳ mà không chặn 3 streaming query.
- **Gap**: Đây là khoảng trống lớn nhất của hệ thống (phải xây mới gần như toàn bộ). Đồng thời theo audit Phase 1, tổng RAM cụm Docker (Kafka + Spark + Postgres + Grafana) phải giữ dưới trần `~5.10 GB` trong WSL2 `6 GB` sau khi xử lý nút thắt đĩa và `.wslconfig`.

### 2.4. Batch ML / ERA5-Land
- **Hiện trạng (As-Is)**:
  - Đã có dữ liệu và script tải/chuẩn hóa ERA5-Land cho **An Giang – Đồng Tháp** giai đoạn `2018–2025` (`data/raw/era5land_angiang_2018..2025.nc`, `data/processed/train.parquet`, `val.parquet`, `test.parquet`).
  - Chia dữ liệu tĩnh (`Train 2018–2022`, `Val 2023`, `Test 2024–2025`) và có hỗn hợp giữa `scikit-learn` (`RandomForestRegressor`, `Ridge`) với `PyTorch` LSTM (`train_single_lstm.py`, `run_residual_suite.py`).
  - Múi giờ chuẩn của dữ liệu/hợp đồng hiện tại là **UTC** (`00:00 UTC`).
- **Mục tiêu V4.0 (To-Be)**:
  - Dữ liệu ERA5-Land vùng **Bến Tre – Trà Vinh giai đoạn `2019–2024`**.
  - Thuần Python **`scikit-learn`** (không dùng PyTorch/DL4J), kiểm định **walk-forward `2019–2023`**, khóa cứng tập test **`2024`**, và xuất kết quả/metadata dạng **JSON theo múi giờ UTC+7**.
- **Gap**: Cần cấu hình lại bounding box & dải năm trong `crawl_era5_land.py` và pipeline chuẩn hóa, bỏ lớp đặc trưng khoảng cách sông Tiền/Hậu cố định cho An Giang, viết lại vòng lặp đánh giá walk-forward `2019–2023` + locked test `2024`, xây bộ exporter JSON UTC+7, và lưu ý kiểm tra tương thích wheel `scikit-learn`/`pyarrow` trên Python `3.14.4` (hoặc ghim Python `3.11/3.12` trong container/venv như Phase 1 cảnh báo).

### 2.5. Serving / Dashboard
- **Hiện trạng (As-Is)**:
  - `stitch_smart_irrigation_decision_platform/server.js` phục vụ trên cổng `3000`, dùng SQLite (`data/irrigation.db` qua `sqliteStore.js`) và dữ liệu tĩnh 42 ô An Giang/Đồng Tháp (`pilot_cells.json`). Đáng chú ý, endpoint `/actuator/health/readiness/web` ở `server.js:18` đang trả chuỗi tĩnh `PostgreSQL` dù hệ thống chưa kết nối PostgreSQL thật.
  - Chưa có PostgreSQL 16, chưa có Grafana, chưa có view fail-safe theo thời gian hết hạn lệnh.
- **Mục tiêu V4.0 (To-Be)**:
  - **PostgreSQL 16** lưu bảng `realtime_decisions` và cung cấp view fail-safe **`valve_command`** (nếu bản ghi quyết định quá hạn **`> 60s`** thì tự động trả trạng thái an toàn **`OFF`**).
  - **Grafana Dashboard** (cổng `3000`) kết nối trực tiếp PostgreSQL 16 để trực quan hóa diễn biến độ mặn `EC_w`, proxy `EC_e` 72h, độ ẩm đất, trạng thái van `ON/OFF`/rửa mặn, chỉ số DLQ và độ trễ pipeline.
- **Gap**: Cần bổ sung container `postgres:16-alpine` (xử lý xung đột cổng `5432` với `postgresql-x64-17` trên Windows đã ghi nhận ở Phase 1), viết DDL tạo bảng `realtime_decisions` + view `valve_command`, dựng container Grafana kèm datasource/dashboard provisioning JSON, và giải quyết xung đột cổng `3000` nếu giữ Web Node.js song song.

---

## 3. Các Quyết định Kiến trúc Cần Chủ dự án Chốt (Architectural Decisions)

Để bắt đầu Phase 3 mà không gây lệch phạm vi hoặc quá tải tài nguyên máy chủ (`16 GB RAM Host` / trần cụm `~5.10 GB`), cần chủ dự án chốt **3 quyết định** sau:

1. **AD-01 — Chiến lược nhánh mã nguồn & Số phận cụm JVM/DL4J + PyTorch LSTM**:
   - **Phương án A (Khuyến nghị)**: Tạo nhánh mới thuần V4.0 (ví dụ `feat/v4-lean-lakehouse`), chuyển toàn bộ `java-dl4j/`, `train_single_lstm.py`, và các checkpoint `.pt`/`dl4j` sang trạng thái lưu trữ (`DEPRECATE_OR_ARCHIVE`) để giữ đúng trần `< 5.5 GB RAM` & `< 5.5 GB Đĩa` của Lean Edition.
   - **Phương án B**: Giữ song song cả JVM/DL4J và V4.0 trên cùng nhánh chính (tăng rủi ro phình bộ nhớ/đĩa và phức tạp khi bảo trì test suite).

2. **AD-02 — Kiến trúc Phục vụ & Giao diện (`PostgreSQL 16 + Grafana` vs. `Web Node.js/SQLite/GIS/Sentinel`)**:
   - **Phương án A (Khuyến nghị cho V4.0 Core)**: Triển khai thuần **PostgreSQL 16 + Grafana** (cổng `3000`) theo đúng đặc tả V4.0 và kịch bản demo 8–10 phút; tạm tách `stitch_smart_irrigation_decision_platform/` (và Sentinel Assistant) khỏi phạm vi lõi để tiết kiệm RAM và thời gian triển khai 4 tuần.
   - **Phương án B (Hybrid)**: Giữ Web GIS + Sentinel Assistant chạy phụ trợ ở cổng khác (ví dụ `3001`), thay `sqliteStore.js` bằng truy vấn đọc từ PostgreSQL 16 và cập nhật lại bản đồ từ An Giang – Đồng Tháp sang Bến Tre – Trà Vinh.

3. **AD-03 — Ngôn ngữ triển khai 1 Spark App & Phạm vi Firmware Wokwi ESP32**:
   - **Phương án A (Khuyến nghị)**: Viết Spark App duy nhất (`Q1`, `Q2`, `Q3` + `maint`) bằng **PySpark** trong `src/streaming/` (đồng nhất 100% stack Python với `scikit-learn` và Simulator, không cần Maven build), đồng thời đưa `firmware/` (Wokwi ESP32) vào nhóm `OPTIONAL_HYBRID` ngoài phạm vi benchmark V4.0 (dùng Python Kafka Simulator tạo sóng mặn bán nhật triều & burst `60k–360k` tin).
   - **Phương án B**: Tận dụng khung Maven `java-dl4j/pom.xml` (xóa DL4J, thêm `delta-spark` và Postgres JDBC) để viết Spark App bằng Java, hoặc nâng cấp firmware Wokwi ESP32 để giả lập thêm độ mặn EC.
