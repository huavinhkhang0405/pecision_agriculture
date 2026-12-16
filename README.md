# Precision Agriculture & Smart Irrigation Decision Platform

Hệ thống Nông nghiệp Chính xác & Ra quyết định Tưới tiêu Thông minh cho vùng Đồng bằng sông Cửu Long (**An Giang – Đồng Tháp**).

---

## 1. Tổng quan Phiên bản & Cô lập Mã nguồn

| Phiên bản | Vùng mục tiêu | Kiến trúc & Ngăn xếp | Trạng thái & Vị trí |
| --- | --- | --- | --- |
| **V1–V3 (Legacy)** | An Giang – Đồng Tháp (`116` ô đất liền, `42` ô thí điểm) | Python ML, Java DL4J (`java-dl4j/`), Node.js/SQLite (`stitch_smart_irrigation_decision_platform/`), ESP32 Wokwi (`firmware/`) | **Đóng băng (chỉ đọc)** tại tag `v3.0-legacy` và nhánh `legacy/v3-angiang` |
| **V4.0 Lean Edition** | **An Giang – Đồng Tháp** (`42` ô thí điểm, `500` trạm bơm ảo, kịch bản `EC_w` cực đoan + chuỗi ERA5-Land `2018–2025` có sẵn) | Kafka KRaft, PySpark 3.5.3 (1 App / 3 Queries + `maint`), Delta Lake 3.2, `scikit-learn`, PostgreSQL 16, Grafana | **Đang phát triển** trên nhánh `feat/v4-lean-lakehouse`, cô lập 100% trong thư mục [`v4/`](./v4/README.md) |

> [!IMPORTANT]
> Toàn bộ mã nguồn, Docker, SQL, Grafana và test của **V4.0** chỉ được phát triển bên trong `v4/` (ngoại lệ `.github/` chỉ `TV1` được sửa). **Tuyệt đối không** sửa đè `src/`, `configs/`, `tests/`, `data/`, `java-dl4j/`, `firmware/` hay `stitch_smart_irrigation_decision_platform/` ở thư mục gốc để bảo toàn hoàn toàn baseline V1–V3.

---

## 2. Chiến lược Nhánh Git

| Nhánh / Tag | Vai trò | Quy tắc |
| --- | --- | --- |
| `main` | Nhánh mặc định (mốc V1–V3 + `README.md` trang chủ repo) | Chỉ hiển thị tài liệu tổng quan; không phát triển code V4.0 trực tiếp trên đây |
| `v3.0-legacy` (Tag) & `legacy/v3-angiang` | Lưu trữ bất biến V1–V3 | **Chỉ đọc hoàn toàn** (Lock branch, Block force push, Restrict deletions) |
| `feat/v4-lean-lakehouse` | Nhánh tích hợp chính của **V4.0 Lean Edition** | **Chỉ nhận qua Pull Request** khi CI Xanh + TV1 Review Logic |
| `feat/s1-tv2-contract-streaming`, `feat/s1-tv3-sim-ml` | Nhánh làm việc cá nhân Sprint 1 | Tách từ `feat/v4-lean-lakehouse`, rebase trước khi mở PR ngược về `feat/v4-lean-lakehouse` |

---

## 3. Phân công Thành viên Sprint 1 (3 Core Devs) & Lộ trình Nhân sự

Trong **Sprint 1 (Gate: PoC P1)**, chỉ **3 Core Devs (`TV1`, `TV2`, `TV3`)** tham gia triển khai mã nguồn. Hai thành viên còn lại (`TV4`, `TV5`) **không** code Sprint 1 và sẽ tham gia từ **Sprint 2–4** (Grafana Dashboard, tổng hợp bằng chứng PoC, `tuning_changelog.md`, báo cáo & slide).

| Thành viên | Vai trò Sprint 1 | Nhánh làm việc | Phạm vi tệp / thư mục được phép chỉnh sửa |
| --- | --- | --- | --- |
| **TV1** (`@huavinhkhang0405`) | Tech Lead, Hạ tầng Host, CI, PostgreSQL & Spark App | `feat/v4-lean-lakehouse` *(hoặc `feat/s1-tv1-host-infra`)* | `.github/workflows/v4-ci.yml`, `.github/CODEOWNERS`, `v4/docker-compose.yml`, `v4/Dockerfile.spark`, `v4/requirements-streaming.txt`, `v4/configs/fairscheduler.xml`, `v4/sql/01_init_schema.sql`, `v4/scripts/`, `v4/src/streaming/app.py`, `v4/tests/poc/test_p1_ram_oom_maint.py` |
| **TV2** | Data Contract v4, Nông học An Giang–Đồng Tháp & Streaming Core | `feat/s1-tv2-contract-streaming` | `v4/configs/schemas/`, `v4/configs/v4_contract.yaml`, `v4/configs/agronomic_angiang_dongthap.yaml`, `v4/src/streaming/contract_validator.py`, `state_machine_core.py`, `q1_fast_path.py`, `q2_bronze_dlq.py`, `q3_silver.py`, `maint_worker.py`, `v4/tests/unit/test_contract_validator.py`, `test_state_machine_core.py` |
| **TV3** | Simulator 500 Trạm (42 ô AG–ĐT) & Batch ML Foundation | `feat/s1-tv3-sim-ml` | `v4/configs/stations_500.yaml`, `v4/tests/fixtures/`, `v4/src/simulator/kafka_telemetry_sim.py`, `v4/src/ml_batch/fao56_et0.py`, `metrics.py`, `era5_angiang_loader.py`, `v4/Dockerfile.ml`, `v4/requirements-ml.txt`, `v4/tests/unit/test_fao56_metrics.py`, `test_simulator_dryrun.py` |

*(Ghi chú: TV1 cập nhật [`.github/CODEOWNERS`](./.github/CODEOWNERS) theo đúng 3 Core Devs để không nghẽn duyệt PR ở Sprint 1.)*

---

## 4. Hướng dẫn Xem Task Sprint 1 & Cổng Nghiệm thu (`v4/docs/sprint1/`)

Toàn bộ kế hoạch chi tiết, bảng kế thừa từ V1–V3, đầu vào/đầu ra (**I-O-V**) và cổng nghiệm thu 3 lớp cho Sprint 1 đã được chốt tại `v4/docs/sprint1/` trên nhánh `feat/v4-lean-lakehouse`:

| Vai trò | Nhánh làm việc Sprint 1 | Phiếu Nhiệm vụ & Cổng Nghiệm thu |
| --- | --- | --- |
| **Tổng quan Sprint 1** | `feat/v4-lean-lakehouse` | [`v4/docs/sprint1/00_sprint1_master_plan.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/00_sprint1_master_plan.md) |
| **TV1** (`@huavinhkhang0405`) | `feat/v4-lean-lakehouse` | [`v4/docs/sprint1/01_tv1_host_infra.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/01_tv1_host_infra.md) |
| **TV2** *(Contract & Streaming)* | `feat/s1-tv2-contract-streaming` | [`v4/docs/sprint1/02_tv2_contract_streaming.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/02_tv2_contract_streaming.md) |
| **TV3** *(Simulator & ML Base)* | `feat/s1-tv3-sim-ml` | [`v4/docs/sprint1/03_tv3_sim_ml.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/03_tv3_sim_ml.md) |

### 3 mốc nghiệm thu trong Sprint 1
1. **Gate 1A (`T+0h–T+2h` — Contract Freeze + CI Live):** **TV1** dựng `.github/workflows/v4-ci.yml` (`< 2 phút`), cập nhật `CODEOWNERS` và `v4/sql/01_init_schema.sql`; **TV2** chốt `telemetry.v4.json`, `dlq_record.v4.json`, `v4_contract.yaml`; **TV3** chốt `stations_500.yaml`, `sample_telemetry.jsonl`, mock `forecasts/date=YYYY-MM-DD.json` (UTC+7).
2. **Gate 1B (`Sáng Thứ 5` — PR Freeze):** Rebase từ `origin/feat/v4-lean-lakehouse`, chạy `pytest` cục bộ pass 100%, mở PR vào `feat/v4-lean-lakehouse`. Cổng kiểm soát 2 tầng: **CI Xanh** (Tầng 1) → **TV1 Review Logic** (Tầng 2).
3. **Gate 1C (`Thứ 5 – Thứ 6` — Host Integration & PoC P1):** Trên máy Host **TV1** (`WSL2 6.3 GiB RAM`, `1.0 GiB Swap`, `30 GB C:`, `Docker 28.3.3`), dựng cụm Docker Lean Edition với 6 JARs offline và chạy `test_p1_ram_oom_maint.py` (`OOMKilled=false`, tổng đĩa `< 5.5 GB`).

---

## 5. Hướng dẫn Onboarding Nhanh cho Core Devs (`TV2`, `TV3`, ~5 phút)

> [!WARNING]
> **BẮT BUỘC DÙNG PYTHON 3.11.** Tuyệt đối **KHÔNG** dùng Python 3.13 hoặc 3.14 vì xung đột với `pandas==2.2.3`, `pyarrow==16.1.0` và `pyspark==3.5.3`. Máy cá nhân `TV2` và `TV3` **không cần cài Spark hay dựng cụm Docker** — chỉ cần Python 3.11 + `pytest`.

### Bước 1: Clone repo và chuyển sang nhánh tích hợp V4.0
```bash
git clone https://github.com/huavinhkhang0405/pecision_agriculture.git
cd pecision_agriculture
git checkout feat/v4-lean-lakehouse
git pull origin feat/v4-lean-lakehouse
```

### Bước 2: Tạo nhánh làm việc riêng cho Sprint 1
```bash
# Chọn đúng lệnh theo vai trò của bạn:
git checkout -b feat/s1-tv2-contract-streaming   # Dành cho TV2
git checkout -b feat/s1-tv3-sim-ml               # Dành cho TV3
```

### Bước 3: Khởi tạo môi trường ảo Python 3.11 (`.venv_v4`)
```bash
python3.11 -m venv .venv_v4

# Kích hoạt môi trường ảo:
# - Windows PowerShell: .\.venv_v4\Scripts\Activate.ps1
# - macOS / Linux / WSL2: source .venv_v4/bin/activate

pip install --upgrade pip pytest ruff pyyaml==6.0.2 jsonschema==4.23.0 pandas==2.2.3 pyarrow==16.1.0 numpy==1.26.4
```

---

## 6. Quy định & Kỷ luật Làm việc Bắt buộc

1. **Cổng kiểm soát PR 2 tầng & Auto-Reject**:
   - **Tầng 1 — GitHub Actions CI (`v4-ci.yml`, `< 2 phút`, đỏ = chặn Merge):** Kiểm tra khóa biên giới `v4/`, chống file rác (`.jar`, `.nc`, `.parquet`, `.joblib`, `.env`), `ruff check --select E9,F63,F7,F82 v4/src v4/tests`, validate JSON/YAML, chạy `pytest` unit test độc lập trên Python 3.11, kiểm tra SQL trên `postgres:16-alpine` và `docker compose -f v4/docker-compose.yml config`.
   - **Tầng 2 — Review Logic (TV1 chỉ review sau khi CI XANH):** Kiểm tra `spark.newSession()`, pre-dedup chống `CardinalityViolation`, UTC+7 ở forecast JSON, `event_uuid` không payload hash, biên `[-24h, +5s]`, `TIMESTAMPTZ` và không hardcode ngày tĩnh trong SQL.
2. **Quy trình Rebase & Pull Request**:
   ```bash
   git fetch origin
   git rebase origin/feat/v4-lean-lakehouse
   ruff check --select E9,F63,F7,F82 v4/src v4/tests
   pytest
   ```
   Điền đầy đủ checklist theo [`.github/pull_request_template.md`](./.github/pull_request_template.md) và gắn Issue (`Closes #<số_issue>`).
3. **Git Hygiene**:
   - `.gitignore` đã chặn `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`, `.venv_v4/`, `v4/data/`, `v4/volumes/`. Không dùng `git add -f`.
   - [`.gitattributes`](./.gitattributes) ép `eol=lf` cho `.sh`, `.py`, `.sql`, `.yml`, `.yaml`, `.json`, `.xml`, `Dockerfile*`.
