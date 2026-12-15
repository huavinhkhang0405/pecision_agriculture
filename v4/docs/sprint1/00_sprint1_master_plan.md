# Sprint 1 Master Plan: Hạ tầng Lean Edition, Contract V4 & Cổng Nghiệm thu P1

- **Dự án:** V4.0 Lean Edition (Hệ thống Lakehouse thời gian thực tưới tiêu & giám sát xâm nhập mặn Bến Tre – Trà Vinh, 500 trạm)
- **Mục tiêu Sprint 1 (Tuần 1):** Dựng cụm Docker cô lập 100% khỏi Python `3.14.4` trên Host, đóng băng bộ Contract V4 + Fixture mẫu, thông luồng 1 PySpark App skeleton (`Q1`/`Q2`/`Q3` + `maint`) và vượt qua **PoC P1** (`0` `OOMKilled`, tổng đĩa `< 5.5 GB`).
- **Nhánh tích hợp:** `feat/v4-lean-lakehouse` (bảo vệ PR-only; nhánh cũ `legacy/v3-angiang` và tag `v3.0-legacy` đóng băng tuyệt đối).
- **Môi trường chuẩn toàn nhóm:** **Python 3.11** (cấm 3.13/3.14), khóa cứng `pyspark==3.5.3`, `delta-spark==3.2.1`, `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2`, `jsonschema==4.23.0`, `confluent-kafka==2.5.3`.
- **Ngưỡng phần cứng Host (Sprint 0 Baseline):** WSL2 `6.3 GiB` RAM (`.wslconfig` `memory=6656MB`, `processors=4`), `1.0 GiB` Swap (`swap=1GB`, `sparseVhd=true`), ổ `C:` trống `>= 30 GB`, Docker `28.3.3` / Compose `v2.39.2-desktop.1`, cổng PG16 map `5433:5432` (tránh `postgresql-x64-17` trên cổng `5432`).

---

## 1. Sơ đồ Phụ thuộc & Bàn giao 5 Thành viên qua 3 Cổng (Gate 1A → 1B → 1C)

```mermaid
flowchart LR
    subgraph G1A["Gate 1A: T+0h..T+2h (CI Live + Contract Freeze)"]
        TV1_A["TV1: .github/workflows/v4-ci.yml + Branch Protection + CODEOWNERS"]
        TV2_A["TV2: telemetry.v4.json + dlq_record.v4.json + stations_500.yaml + sample_telemetry.jsonl"]
        TV4_A["TV4: forecasts/date=YYYY-MM-DD.json (UTC+7 mock)"]
        TV5_A["TV5: v4/sql/01_init_schema.sql (D-2..D+7 + DEFAULT + valve_command)"]
    end

    subgraph PAR["Song song T+2h..T4 (Khong cho doi nhau)"]
        TV1_B["TV1: Docker Compose + Dockerfile.spark + 6 JARs + app.py"]
        TV2_B["TV2: contract_validator.py + Simulator 50 msg/s + Unit Test"]
        TV3_B["TV3: state_machine_core.py + Q1/Q2/Q3/maint + Unit Test"]
        TV4_B["TV4: Dockerfile.ml + fao56_et0.py + metrics.py + era5_bentre_travinh.py"]
        TV5_B["TV5: Grafana Provisioning/Dashboard + test_p1_ram_oom_maint.py"]
    end

    subgraph G1B["Gate 1B: Sang T5 PR Freeze (CI Xanh + TV1 Review Logic)"]
        CI["Lop 1: GitHub Actions v4-ci.yml (< 2 phut)"]
        REV["Lop 2: TV1 Review Logic Diff & Merge theo thu tu"]
    end

    subgraph G1C["Gate 1C: T5..T6 Host Integration & PoC P1"]
        HOST["Lop 3: May Host TV1 - docker stats, OOMKilled=false, Dia < 5.5 GB, P1 Pass"]
    end

    TV1_A --> PAR
    TV2_A --> TV1_B
    TV2_A --> TV3_B
    TV2_A --> TV4_B
    TV4_A --> TV3_B
    TV5_A --> TV1_B
    TV5_A --> TV3_B

    TV1_B --> G1B
    TV2_B --> G1B
    TV3_B --> G1B
    TV4_B --> G1B
    TV5_B --> G1B

    CI --> REV --> HOST
```

---

## 2. Cơ chế Contract-First (Gate 1A — Mốc T+0h..T+2h đầu Sprint 1)

Để 5/5 thành viên code song song mà không bị chặn chéo, 4 đầu việc sau **bắt buộc** hoàn tất và đẩy lên `feat/v4-lean-lakehouse` trong 2 giờ đầu:

| Thành viên | Sản phẩm bàn giao Gate 1A | Đường dẫn chốt | Người nhận mở khóa |
| --- | --- | --- | --- |
| **TV1** | CI siêu nhẹ + Branch Protection + cập nhật `CODEOWNERS` thật | `.github/workflows/v4-ci.yml`, `.github/CODEOWNERS` | Toàn nhóm (`TV2–TV5`) |
| **TV2** | Schema V4, danh sách 500 trạm & ~1.000 dòng fixture (chuẩn/trễ/lỗi) | `v4/configs/schemas/telemetry.v4.json`, `dlq_record.v4.json`, `v4/configs/stations_500.yaml`, `v4/tests/fixtures/sample_telemetry.jsonl` | `TV1`, `TV3`, `TV4` |
| **TV4** | Mock dự báo UTC+7 theo từng `cell_id` | `v4/tests/fixtures/forecasts/date=2026-12-15.json` | `TV3` (Q1 đọc dự báo) |
| **TV5** | DDL PostgreSQL 16 phân vùng động UTC + view fail-safe | `v4/sql/01_init_schema.sql` | `TV1` (init PG16), `TV3` (sink Q1) |

> **Lưu ý cập nhật `.github/CODEOWNERS` ở T+0h–T+2h:** File `.github/CODEOWNERS` hiện tại đang dùng placeholder `@tv2..@tv5` và chưa liệt kê `/.github/`, `/v4/.env.example`, `/v4/src/streaming/state_machine_core.py`, `/v4/tests/unit/`, `/v4/tests/fixtures/`. TV1 cần bổ sung các đường dẫn này và thay bằng GitHub username thật ngay tại Gate 1A.

---

## 3. Phân định Ranh giới Cổng Kiểm soát 3 Lớp

| Lớp | Công cụ / Người thực hiện | Phạm vi kiểm tra | Điều bị CẤM tuyệt đối |
| --- | --- | --- | --- |
| **Lớp 1: GitHub Actions CI** | `.github/workflows/v4-ci.yml` (tự động, `< 2 phút`, chặn Merge nếu ĐỎ) | 1. Khóa biên giới `v4/` (ngoại lệ `.github/` chỉ TV1) & chặn `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`.<br>2. `ruff check --select E9,F63,F7,F82 v4/src v4/tests` trên Python 3.11.<br>3. Validate cú pháp JSON/YAML trong `v4/configs/` & `v4/tests/fixtures/`.<br>4. `pytest` trên Python 3.11 (unit test độc lập không cần Spark/Kafka).<br>5. Bật `postgres:16-alpine` chạy `v4/sql/01_init_schema.sql` (check phân vùng `D-2..D+7` + view `valve_command > 60s -> OFF`) & `docker compose -f v4/docker-compose.yml config`. | **CẤM** build `Dockerfile.spark`, **CẤM** tải 6 JAR, **CẤM** dựng cụm Spark/Kafka hoặc chạy PoC P1–P7 trên GitHub Actions; **CẤM** ép formatter `black`/`flake8` full. |
| **Lớp 2: Review Logic** | **TV1** (`@huavinhkhang0405`) — **chỉ thực hiện sau khi Lớp 1 XANH** | Soi lỗi phân tán & nghiệp vụ trên GitHub Diff: `spark.newSession()` trong `maint_worker.py`, pre-dedup chống `CardinalityViolation`, quy đổi UTC+7 ở JSON dự báo, `event_uuid` không chứa payload hash, biên `[-24h, +5s]` so với `LogAppendTime`, `TIMESTAMPTZ`, không hardcode ngày tĩnh trong SQL. | Không review bằng miệng/chat ngoài GitHub PR; không bấm Approve khi CI đỏ hoặc chưa rebase. |
| **Lớp 3: Host Integration** | **TV1** trên máy Host (`WSL2 6.3 GiB`, Docker `28.3.3`) | Tải 6 JAR offline, build `Dockerfile.spark` (UID `185`), chạy `docker compose up -d --build`, thực thi `test_p1_ram_oom_maint.py` 30 phút @ 50 msg/s + `maint` mỗi 5 phút: `OOMKilled=false`, `docker stats` vừa ngưỡng, tổng đĩa `< 5.5 GB`, Kafka segment `32 MB`. | Không chạy `spark-submit` từ `.venv` Python `3.14.4` của Host; không mở cùng lúc 5 DB Windows (`5432` conflict). |

---

## 4. Ma trận Tổng hợp Input – Output – Nghiệm thu (TV1–TV5)

| TV | Nhánh Git | Input chính | Output bắt buộc (`v4/`) | Lệnh kiểm tra Lớp 1 (CI / Local) | Trọng tâm Lớp 2 (TV1 Review) |
| --- | --- | --- | --- | --- | --- |
| **TV1** | `feat/s1-tv1-host-infra` | `01_hardware_env_audit.md`, `03_v4_feasibility_risks.md`, `04_upgrade_execution_plan.md`, Gate 1A TV2/TV5 | `.github/workflows/v4-ci.yml`, `CODEOWNERS`, `.env.example`, `docker-compose.yml`, `Dockerfile.spark`, `requirements-streaming.txt`, `fairscheduler.xml`, `app.py`, `scripts/*` | `docker compose -f v4/docker-compose.yml config`; `ruff`; `actionlint`/YAML | Quyền UID `185` `/data/lakehouse`, 6 JARs, `SPARK_DAEMON_MEMORY=128m`, `KAFKA_LOG_SEGMENT_BYTES=33554432`, `json-file` 100% service |
| **TV2** | `feat/s1-tv2-contract-sim` | `telemetry.v1.json`, `dlq_record.v1.json`, `iot_telemetry_generator.py`, `edge_sensor_node.py` | `configs/schemas/*.json`, `v4_contract.yaml`, `stations_500.yaml`, `src/simulator/*`, `contract_validator.py`, `fixtures/sample_telemetry.jsonl`, `tests/unit/test_tv2_*.py` | `python3 -m pytest v4/tests/unit/test_tv2_contract_validator.py`; JSON/YAML check; `ruff` | Đồng nhất kiểu `station_id`/`cell_id` giữa telemetry & DLQ, `event_uuid` không payload hash, biên `[-24h, +5s]` |
| **TV3** | `feat/s1-tv3-streaming-state` | `03_v4_feasibility_risks.md`, `04_upgrade_execution_plan.md`, Gate 1A TV2/TV4/TV5 | `agronomic_bentre_travinh.yaml`, `state_machine_core.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`, `tests/unit/test_tv3_*.py` | `python3 -m pytest v4/tests/unit/test_tv3_state_machine_core.py`; YAML check; `ruff` | `spark.newSession()` + `shuffle.partitions=32` ở `maint`, pre-dedup `station_id`, Q1 No Watermark, Q2 là đầu mối DLQ duy nhất |
| **TV4** | `feat/s1-tv4-ml-era5` | `build_features.py` (`calculate_fao56_et0`), `metrics.py`, `crawl_era5_land.py`, `merge_and_process.py`, `make_dataset.py` | `Dockerfile.ml`, `requirements-ml.txt`, `src/ml_batch/{fao56_et0,metrics,era5_bentre_travinh}.py`, `fixtures/forecasts/date=2026-12-15.json`, `tests/unit/test_tv4_*.py` | `python3 -m pytest v4/tests/unit/test_tv4_ml_core.py`; JSON check; `ruff` | Múi giờ `UTC+7` (`date_utc7`), ghi file `.tmp` + `os.replace()`, bỏ hardcode `era5land_angiang_*.nc` & `2922` |
| **TV5** | `feat/s1-tv5-pg-grafana-qa` | `01_hardware_env_audit.md`, `03_v4_feasibility_risks.md`, `04_upgrade_execution_plan.md` | `sql/01_init_schema.sql`, `grafana/provisioning/*`, `grafana/dashboards/v4_irrigation_salinity.json`, `tests/poc/test_p1_ram_oom_maint.py`, `docs/tuning_changelog.md` | `psql` trên `postgres:16-alpine` chạy `01_init_schema.sql` + assert `D-2..D+7` & view `valve_command`; JSON/YAML; `ruff` | `DO $$ ... END $$;` động UTC (không hardcode ngày), `TIMESTAMPTZ`, `ON CONFLICT` khớp PK phân vùng, Grafana port/datasource `5432` nội bộ |

---

## 5. Điều kiện Loại trực tiếp PR (Auto-Reject)

TV1 **đóng / yêu cầu sửa ngay (Request Changes)** nếu PR vi phạm bất kỳ điểm nào sau:
1. Trạng thái GitHub Actions CI (`v4-ci.yml`) **ĐỎ**.
2. Sửa tệp ngoài phạm vi `CODEOWNERS` (đặc biệt chạm vào mã nguồn V1–V3: `src/`, `configs/`, `java-dl4j/`, `stitch_smart_irrigation_decision_platform/`, `tests/`).
3. Thiếu unit test tương ứng hoặc không đính kèm log `pytest` trong mô tả PR (`.github/pull_request_template.md`).
4. Hardcode ngày tĩnh trong SQL (`2026-12-15`...) hoặc thiếu `TIMESTAMPTZ`.
5. Commit tệp cấm (`.jar`, `.nc`, `.parquet`, `.joblib`, `.env`, `__pycache__/`, `.venv_v4/`) hoặc sai chuẩn xuống dòng `CRLF`.
6. Chưa `git rebase origin/feat/v4-lean-lakehouse` trước khi mở PR.

---

## 6. Quy trình TV1 Duyệt PR & Tích hợp Cuối tuần (Thứ 5 – Thứ 6)

1. **Sáng Thứ 5 (Gate 1B — PR Freeze):** TV2–TV5 rebase từ `origin/feat/v4-lean-lakehouse`, chạy `pytest` cục bộ và mở PR liên kết Issue (`Closes #...`).
2. **Thứ tự Review & Merge (`--no-ff` hoặc Squash theo quy định):**
   - Bước 1: Merge **TV2** (Contract, Validator, Simulator) → chuẩn hóa schema & fixture.
   - Bước 2: Merge **TV5** (SQL Schema, Grafana, PoC P1 test) → chốt DDL PostgreSQL 16 & kịch bản test.
   - Bước 3: Merge **TV4** (Batch ML skeleton, `fao56_et0.py`, `metrics.py`, Forecast fixture).
   - Bước 4: Merge **TV3** (State machine core, `Q1/Q2/Q3/maint`) → đối khớp cột với TV2 & TV5.
   - Bước 5: Merge **TV1** (`docker-compose.yml`, `Dockerfile.spark`, `app.py`, `scripts/`) → gắn kết toàn cụm.
3. **Thứ 5 chiều – Thứ 6 (Gate 1C — Host Integration trên máy TV1):**
   - Chạy `v4/scripts/preflight_check.sh` và `v4/scripts/download_jars.sh` (tải đủ 6 JAR vào `v4/opt/jars/`).
   - Dừng 5 dịch vụ DB Windows (`Stop-Service postgresql-x64-17, MSSQLSERVER, 'MSSQL$SQLEXPRESS', MongoDB, Redis`).
   - Dựng cụm `docker compose -f v4/docker-compose.yml up -d --build` và chạy `pytest -m poc v4/tests/poc/test_p1_ram_oom_maint.py`.
   - Chụp `docker stats --no-stream`, xác nhận `OOMKilled=false` ở tất cả container, kiểm tra tổng đĩa `< 5.5 GB`, cập nhật kết quả vào `v4/docs/tuning_changelog.md` (do TV5 ghi nhận).
