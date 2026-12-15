# Sprint 1 Master Plan — V4.0 Lean Edition (3 Core Devs: An Giang – Đồng Tháp)

- **Chế độ**: Kế hoạch triển khai & Cổng nghiệm thu I-O-V (Gate: **PoC P1**)
- **Phạm vi khu vực & dữ liệu (KHÓA CỨNG)**: Giữ nguyên bộ dữ liệu **An Giang – Đồng Tháp** (`116` ô đất liền `0..115`, `42` ô thí điểm `CELL_000`–`CELL_041` gồm `27` An Giang & `15` Đồng Tháp; tọa độ `10.10°N–11.00°N`, `104.70°E–105.80°E`; chuỗi ERA5-Land `2018–2025` đã tiền xử lý sẵn trong repo). **KHÔNG** tải lại ERA5-Land Bến Tre – Trà Vinh. Kết hợp kịch bản biến động chất lượng nước / `EC_w` cực đoan trên 500 trạm bơm ảo gắn vào `42` ô thí điểm.
- **Nhân sự Sprint 1**: **3 Core Devs** (`TV1`, `TV2`, `TV3`).
  - *Ghi chú Sprint 2–4*: `TV4` và `TV5` **không** tham gia code Sprint 1; sẽ tham gia từ **Sprint 2–4** để triển khai Grafana Dashboard, tổng hợp bằng chứng PoC P1–P7, cập nhật `tuning_changelog.md`, hoàn thiện báo cáo và slide bảo vệ.

---

## 1. Sơ đồ Phụ thuộc & Bàn giao qua 3 Cổng (Gate 1A → Gate 1B → Gate 1C)

```mermaid
flowchart LR
    subgraph G1A["Gate 1A: T+0h..T+2h (Contract Freeze + CI Live)"]
        TV1_1A["TV1: .github/workflows/v4-ci.yml + CODEOWNERS + 01_init_schema.sql"]
        TV2_1A["TV2: telemetry.v4.json + dlq_record.v4.json + v4_contract.yaml"]
        TV3_1A["TV3: stations_500.yaml + sample_telemetry.jsonl + mock forecast UTC+7"]
    end

    subgraph G1B["Gate 1B: Sáng T5 PR Freeze (CI Xanh + TV1 Review Logic)"]
        TV2_1B["TV2 PR: agronomic_angiang_dongthap.yaml + state_machine_core.py + validator + Q1/Q2/Q3/maint + pytest"]
        TV3_1B["TV3 PR: kafka_telemetry_sim.py + fao56_et0.py + metrics.py + era5_angiang_loader.py + Dockerfile.ml + pytest"]
        REV["TV1 Review Logic trên GitHub Diff (chỉ review khi CI Xanh)"]
    end

    subgraph G1C["Gate 1C: T5..T6 Host Integration & PoC P1 (Máy TV1)"]
        INFRA["TV1 Host: 6 JARs offline + Dockerfile.spark + docker-compose.yml + app.py"]
        POC1["test_p1_ram_oom_maint.py: 50 msg/s + maint newSession() + OOMKilled=false + Disk < 5.5 GB"]
    end

    TV1_1A --> TV2_1B
    TV1_1A --> TV3_1B
    TV2_1A --> TV2_1B
    TV2_1A --> TV3_1B
    TV3_1A --> TV2_1B
    TV2_1B --> REV
    TV3_1B --> REV
    REV --> INFRA
    INFRA --> POC1
```

---

## 2. Phân định Ranh giới Kiểm soát PR 2 Tầng & Host Integration

| Tầng kiểm soát | Nơi chạy & Thời gian | Hạng mục kiểm tra bắt buộc | Điều kiện PASS / Chặn |
| --- | --- | --- | --- |
| **Tầng 1: GitHub Actions CI (`.github/workflows/v4-ci.yml`)** | GitHub Runner (`< 2 phút`), dựng ở **T+0h–T+2h** | 1. Khóa biên giới (`v4/` only, trừ `.github/` của TV1) & cấm `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`.<br>2. `ruff check --select E9,F63,F7,F82 v4/src v4/tests` trên **Python 3.11** (không ép formatter).<br>3. Validate JSON/YAML trong `v4/configs/` và `v4/tests/fixtures/`.<br>4. `pytest` unit test độc lập trên Python 3.11 (không cần cụm Spark/Kafka).<br>5. Service `postgres:16-alpine` chạy `v4/sql/01_init_schema.sql` (phân vùng động `D-2..D+7`, view `valve_command > 60s -> OFF`) + `docker compose -f v4/docker-compose.yml config`. | **Đỏ = Chặn nút Merge**. **CẤM** build `Dockerfile.spark`, tải 6 JAR, chạy Spark/Kafka hay PoC P1–P7 trên CI. |
| **Tầng 2: Review Logic bằng mắt người** | GitHub PR Diff (**TV1** thực hiện, **chỉ sau khi CI XANH**) | 1. `maint_worker.py` dùng `spark.newSession()` (`shuffle.partitions=32`).<br>2. `q1_fast_path.py` pre-dedup theo `station_id` trước `UPSERT` `station_current_status` (chống `CardinalityViolation`).<br>3. JSON dự báo dùng múi giờ **UTC+7**, ghi nguyên tử `.tmp` + `os.replace()`.<br>4. `event_uuid` không chứa `payload_hash`; `raw_event_time` kẹp `[-24h, +5s]` so với `LogAppendTime`.<br>5. SQL dùng `TIMESTAMPTZ` & `DO $$ ... END $$;` động, **không** hardcode ngày tĩnh. | **TV1 Approve** trước khi merge vào `feat/v4-lean-lakehouse`. |
| **Tầng 3: Host Integration (Gate 1C)** | Máy Host **TV1** (WSL2 `6.3 GiB` RAM, `1.0 GiB` Swap, `30 GB C:`, Docker `28.3.3`) | Tải 6 JARs offline vào `v4/opt/jars/`, dựng `docker-compose.yml`, chạy `app.py` + simulator 50 msg/s và `test_p1_ram_oom_maint.py`. | `OOMKilled=false` 100%, tổng đĩa `< 5.5 GB`, Kafka segment `32 MB`, `maint` không treo Driver/Q1. |

---

## 3. Ma trận Kế thừa từ V1–V3 (An Giang – Đồng Tháp) vs. Viết mới trong `v4/`

| Tài sản nguồn V1–V3 | Đường dẫn đích trong `v4/` | Chế độ | Điểm kế thừa & nâng cấp trọng tâm | Dev |
| --- | --- | --- | --- | --- |
| `docker-compose.lite.yml`, `requirements.txt`, `.github/CODEOWNERS` | `v4/docker-compose.yml`, `v4/requirements-streaming.txt`, `.github/CODEOWNERS` | Nâng cấp | Từ Kafka đơn lẻ sang cụm Lean Edition (Kafka KRaft + Spark Master/Driver/2 Workers + PG16 + Grafana); khóa Python 3.11 & 3 Core Devs. | **TV1** |
| *(Chưa có)* | `.github/workflows/v4-ci.yml`, `v4/Dockerfile.spark`, `v4/scripts/download_jars.sh`, `v4/configs/fairscheduler.xml`, `v4/sql/01_init_schema.sql`, `v4/src/streaming/app.py`, `v4/tests/poc/test_p1_ram_oom_maint.py` | Viết mới | CI fail-fast `< 2m`; 6 JARs offline; SQL phân vùng động `D-2..D+7` + `DEFAULT` + view `valve_command`; Spark 1 App / 3 Queries + `maint`. | **TV1** |
| `configs/schemas/telemetry.v1.json`, `configs/schemas/dlq_record.v1.json`, `configs/temporal_contract.yaml`, `configs/dlq_contract.yaml` | `v4/configs/schemas/telemetry.v4.json`, `v4/configs/schemas/dlq_record.v4.json`, `v4/configs/v4_contract.yaml` | Nâng cấp | Thêm `EC_w`, `VWC`, `rain_flag`, `station_id`, `event_uuid` (không payload hash), `raw_event_time` `[-24h, +5s]`, `LogAppendTime`, đồng nhất `cell_id` string `^CELL_[0-9]{3}$`, 1 đầu mối DLQ (Q2). | **TV2** |
| `configs/agronomic_profiles/rice_alluvial.yaml` | `v4/configs/agronomic_angiang_dongthap.yaml` | Kế thừa + mở rộng | Giữ thông số lúa `OM5451` & đất phù sa (`root_depth=0.3m`, `pwp=0.18`, `mad=0.28`, `fc=0.38`, `saturation=0.52`); bổ sung ngưỡng `EC_w` cực đoan (FAO-29 / TCVN 6773:2000) & quy tắc rửa mặn. | **TV2** |
| *(Chưa có — `src/streaming/` trống)* | `v4/src/streaming/contract_validator.py`, `state_machine_core.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`, `v4/tests/unit/*` | Viết mới | Tách lõi thuần Python `state_machine_core.py` (`k_on=3/k_off=6`, mảng 72h, sort `(raw_event_time, kafka_offset)`) để `pytest` độc lập trước khi bọc vào Spark. | **TV2** |
| `configs/deployment_cells.yaml` | `v4/configs/stations_500.yaml` | Kế thừa + mở rộng | Map 500 trạm bơm ảo vào đúng `cell_id` `CELL_000`–`CELL_041` (`27` An Giang + `15` Đồng Tháp). | **TV3** |
| `src/simulation/iot_telemetry_generator.py` | `v4/src/simulator/kafka_telemetry_sim.py`, `v4/tests/fixtures/sample_telemetry.jsonl` | Nâng cấp | Sửa lỗi lệch schema V1 (`timestamp`, `air_temperature`, int `cell_id`), thêm `confluent-kafka` producer, chế độ `--dry-run`, biến động `EC_w` cực đoan + `rain_flag` + injector trễ/lỗi. | **TV3** |
| `src/features/build_features.py` (`calculate_fao56_et0`), `src/evaluation/metrics.py` | `v4/src/ml_batch/fao56_et0.py`, `v4/src/ml_batch/metrics.py` | Kế thừa trực tiếp | Copy sạch công thức FAO-56 Penman-Monteith và `rmse/mae/nse/r2_score/water_balance_residual`. | **TV3** |
| `data/processed/{train,val,test}.parquet`, `features_metadata.json`, `scaler_params.json` | `v4/src/ml_batch/era5_angiang_loader.py`, `v4/Dockerfile.ml`, `v4/requirements-ml.txt`, `v4/tests/fixtures/forecasts/date=YYYY-MM-DD.json` | Nâng cấp / Mới | Đọc trực tiếp Parquet ERA5-Land An Giang – Đồng Tháp (`2018–2025`) có sẵn, tạo mock dự báo UTC+7 đủ 42 `cell_id`. | **TV3** |

---

## 4. Ma trận I-O-V Tóm tắt cho 3 Core Devs

| Dev | Nhánh Git | INPUT chính | OUTPUT bàn giao | Cổng nghiệm thu |
| --- | --- | --- | --- | --- |
| **TV1** (`@huavinhkhang0405`) | `feat/v4-lean-lakehouse` | Audit Phase 1–4, Host WSL2 `6.3 GiB` RAM / `30 GB` C:, `docker-compose.lite.yml`, `requirements.txt` | `.github/workflows/v4-ci.yml`, `.github/CODEOWNERS`, `v4/sql/01_init_schema.sql`, `v4/scripts/download_jars.sh`, `v4/Dockerfile.spark`, `v4/requirements-streaming.txt`, `v4/configs/fairscheduler.xml`, `v4/docker-compose.yml`, `v4/src/streaming/app.py`, `v4/tests/poc/test_p1_ram_oom_maint.py` | **Gate 1A** (CI + SQL live T+2h), **Gate 1B** (Review TV2/TV3), **Gate 1C** (PoC P1 pass trên Host) |
| **TV2** | `feat/s1-tv2-contract-streaming` | `telemetry.v1.json`, `dlq_record.v1.json`, `temporal_contract.yaml`, `dlq_contract.yaml`, `rice_alluvial.yaml`, fixtures Gate 1A từ TV1/TV3 | `telemetry.v4.json`, `dlq_record.v4.json`, `v4_contract.yaml`, `agronomic_angiang_dongthap.yaml`, `contract_validator.py`, `state_machine_core.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`, unit tests (`pytest`) | **Gate 1A** (Contracts T+2h), **Gate 1B** (CI Xanh + TV1 Review Logic), **Gate 1C** (Chạy thông trong `app.py`) |
| **TV3** | `feat/s1-tv3-sim-ml` | `deployment_cells.yaml`, `iot_telemetry_generator.py`, `build_features.py`, `metrics.py`, `data/processed/*.parquet`, contracts Gate 1A từ TV1/TV2 | `stations_500.yaml`, `sample_telemetry.jsonl`, `forecasts/date=YYYY-MM-DD.json`, `kafka_telemetry_sim.py`, `fao56_et0.py`, `metrics.py`, `era5_angiang_loader.py`, `Dockerfile.ml`, `requirements-ml.txt`, unit tests (`pytest`) | **Gate 1A** (Fixtures T+2h), **Gate 1B** (CI Xanh + TV1 Review Logic), **Gate 1C** (Bơm 50 msg/s vào Kafka trên Host TV1) |

---

## 5. Kỷ luật Môi trường & Quy tắc Chống Nghẽn

1. **Đồng bộ Python 3.11 (CẤM 3.13/3.14)**: Toàn bộ dev và CI ghim đúng **Python 3.11** và các phiên bản: `pyspark==3.5.3`, `delta-spark==3.2.1`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `confluent-kafka==2.5.3`.
2. **Máy cá nhân TV2 & TV3**: Chỉ cần **Python 3.11 + `pytest`** (không cần cài Spark hay Docker cụm); chạy toàn bộ logic qua `state_machine_core.py`, `contract_validator.py`, `fao56_et0.py`, `metrics.py`, `--dry-run`.
3. **Cô lập nhánh & PR Auto-Reject**: PR sẽ bị **từ chối tự động** nếu: (a) CI `v4-ci.yml` đỏ, (b) sửa tệp ngoài phạm vi `v4/` (trừ `.github/` của TV1), (c) commit `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`, (d) thiếu unit test cho module mới, (e) hardcode ngày tĩnh trong SQL.
