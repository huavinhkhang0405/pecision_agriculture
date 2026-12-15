# Precision Agriculture & Smart Irrigation Decision Platform

Hệ thống Nông nghiệp Chính xác & Ra quyết định Tưới tiêu Thông minh cho vùng Đồng bằng sông Cửu Long.

---

## 1. Tổng quan Phiên bản & Cô lập Mã nguồn

| Phiên bản | Vùng mục tiêu | Kiến trúc & Ngăn xếp | Trạng thái & Vị trí |
| --- | --- | --- | --- |
| **V1–V3 (Legacy)** | An Giang – Đồng Tháp (42 ô) | Python ML, Java DL4J (`java-dl4j/`), Node.js/SQLite (`stitch_smart_irrigation_decision_platform/`), ESP32 Wokwi (`firmware/`) | **Đóng băng (chỉ đọc)** tại tag `v3.0-legacy` và nhánh `legacy/v3-angiang` |
| **V4.0 Lean Edition** | Bến Tre – Trà Vinh (500 trạm) | Kafka, PySpark 3.5.3 (1 App / 3 Queries + `maint`), Delta Lake 3.2, `scikit-learn`, PostgreSQL 16, Grafana | **Đang phát triển** trên nhánh `feat/v4-lean-lakehouse`, cô lập 100% trong thư mục [`v4/`](./v4/README.md) |

> [!IMPORTANT]
> Toàn bộ mã nguồn, Docker, SQL, Grafana và test của **V4.0** chỉ được phát triển bên trong `v4/`. **Tuyệt đối không** sửa đè `src/`, `configs/`, `tests/`, `java-dl4j/`, `firmware/` hay `stitch_smart_irrigation_decision_platform/` ở thư mục gốc để bảo toàn hoàn toàn baseline V1–V3.

---

## 2. Chiến lược Nhánh Git

| Nhánh / Tag | Vai trò | Quy tắc |
| --- | --- | --- |
| `main` | Nhánh mặc định (mốc V1–V3 + `README.md` trang chủ repo) | Chỉ hiển thị tài liệu tổng quan; không phát triển code V4.0 trực tiếp trên đây |
| `v3.0-legacy` (Tag) & `legacy/v3-angiang` | Lưu trữ bất biến V1–V3 | **Chỉ đọc hoàn toàn** (Lock branch, Block force push, Restrict deletions) |
| `feat/v4-lean-lakehouse` | Nhánh tích hợp chính của **V4.0 Lean Edition** | **Chỉ nhận qua Pull Request** (tối thiểu 1 approval + Code Owner review, không push trực tiếp) |
| `feat/s<sprint>-tv<N>-<scope>` | Nhánh làm việc cá nhân theo từng Sprint | Tách từ `feat/v4-lean-lakehouse`, rebase trước khi mở PR ngược về `feat/v4-lean-lakehouse` |

---

## 3. Phân công Thành viên & Phạm vi Sở hữu (`CODEOWNERS`)

Chi tiết phân quyền tự động được khóa tại [`.github/CODEOWNERS`](./.github/CODEOWNERS):

| Thành viên | Vai trò | Phạm vi tệp / thư mục được phép chỉnh sửa |
| --- | --- | --- |
| **TV1** (`@huavinhkhang0405`) | Host, Hạ tầng Docker & Tích hợp (`Admin`) | `/v4/docker-compose.yml`, `/v4/Dockerfile.spark`, `/v4/requirements-streaming.txt`, `/v4/configs/fairscheduler.xml`, `/v4/src/streaming/app.py`, `/v4/scripts/` |
| **TV2** (`@tv2`) | Data Contract & IoT Simulator | `/v4/configs/schemas/`, `/v4/configs/v4_contract.yaml`, `/v4/configs/stations_500.yaml`, `/v4/src/simulator/`, `/v4/src/streaming/contract_validator.py` |
| **TV3** (`@tv3`) | Core Streaming & State Machine | `/v4/configs/agronomic_bentre_travinh.yaml`, `/v4/src/streaming/q1_fast_path.py`, `/v4/src/streaming/q2_bronze_dlq.py`, `/v4/src/streaming/q3_silver.py`, `/v4/src/streaming/maint_worker.py` |
| **TV4** (`@tv4`) | Batch ML & ERA5-Land | `/v4/Dockerfile.ml`, `/v4/requirements-ml.txt`, `/v4/src/ml_batch/` |
| **TV5** (`@tv5`) | PostgreSQL 16, Grafana & QA/PoC | `/v4/sql/`, `/v4/grafana/`, `/v4/tests/poc/`, `/v4/docs/` |

*(Ghi chú: TV1 sẽ cập nhật username GitHub thật thay cho `@tv2`..`@tv5` trong `.github/CODEOWNERS` ngay khi các thành viên accept lời mời Collaborator.)*

---

## 4. Hướng dẫn Xem Task Sprint 1 & Cổng Nghiệm thu (`v4/docs/sprint1/`)

Toàn bộ kế hoạch chi tiết, phạm vi tệp, đầu vào/đầu ra (**I-O-V**) và tiêu chí nghiệm thu 3 lớp cho Sprint 1 đã được chốt tại thư mục `v4/docs/sprint1/` trên nhánh `feat/v4-lean-lakehouse`.

### Cách xem task của bạn
1. **Xem trực tiếp trên GitHub:** Mở liên kết phiếu nhiệm vụ tương ứng với vai trò của bạn ở bảng dưới đây, đồng thời kiểm tra **GitHub Issues / Projects** được gán cho tài khoản của mình để lấy số Issue (`Closes #<số_issue>`) khi mở Pull Request.
2. **Xem trên máy cục bộ:** Sau khi clone và chuyển sang nhánh `feat/v4-lean-lakehouse` (`git pull origin feat/v4-lean-lakehouse`), mở tệp Markdown tương ứng trong `v4/docs/sprint1/`.

| Vai trò | Nhánh làm việc Sprint 1 | Phiếu Nhiệm vụ & Cổng Nghiệm thu |
| --- | --- | --- |
| **Tổng quan Sprint 1** | `feat/v4-lean-lakehouse` | [`v4/docs/sprint1/00_sprint1_master_plan.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/00_sprint1_master_plan.md) |
| **TV1** (`@huavinhkhang0405`) | `feat/s1-tv1-host-infra` *(+ Bootstrap T+0h–T+2h)* | [`v4/docs/sprint1/01_tv1_host_infra.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/01_tv1_host_infra.md) |
| **TV2** *(Data Contract & Simulator)* | `feat/s1-tv2-contract-sim` | [`v4/docs/sprint1/02_tv2_contract_sim.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/02_tv2_contract_sim.md) |
| **TV3** *(Core Streaming & State)* | `feat/s1-tv3-streaming-state` | [`v4/docs/sprint1/03_tv3_streaming_state.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/03_tv3_streaming_state.md) |
| **TV4** *(Batch ML & ERA5-Land)* | `feat/s1-tv4-ml-era5` | [`v4/docs/sprint1/04_tv4_ml_era5.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/04_tv4_ml_era5.md) |
| **TV5** *(PostgreSQL 16, Grafana & QA)* | `feat/s1-tv5-pg-grafana-qa` | [`v4/docs/sprint1/05_tv5_pg_grafana_qa.md`](https://github.com/huavinhkhang0405/pecision_agriculture/blob/feat/v4-lean-lakehouse/v4/docs/sprint1/05_tv5_pg_grafana_qa.md) |

### 3 mốc thời gian cần bám sát trong Sprint 1
- **Gate 1A (`T+0h–T+2h` — Mở khóa song song):** **TV1** dựng CI (`.github/workflows/v4-ci.yml`) + Branch Protection; **TV2, TV4, TV5** đẩy bộ hợp đồng & fixture mẫu lên `feat/v4-lean-lakehouse` để cả 5 thành viên code song song không chờ đợi nhau.
- **Gate 1B (`Sáng Thứ 5` — PR Freeze):** Rebase từ `origin/feat/v4-lean-lakehouse`, chạy `pytest` cục bộ pass 100%, mở PR vào `feat/v4-lean-lakehouse`. PR chỉ được TV1 review logic & merge sau khi **CI XANH**.
- **Gate 1C (`Thứ 5 – Thứ 6` — Host Integration & PoC P1):** TV1 dựng cụm Docker trên Host và chạy `test_p1_ram_oom_maint.py` (`0` `OOMKilled`, tổng đĩa `< 5.5 GB`).

---

## 5. Hướng dẫn Onboarding Nhanh cho Thành viên (TV2–TV5, ~5 phút)

> [!WARNING]
> **BẮT BUỘC DÙNG PYTHON 3.11.** Tuyệt đối **KHÔNG** dùng Python 3.13 hoặc 3.14 vì sẽ gây xung đột với `pandas==2.2.3`, `pyarrow==16.1.0` và `pyspark 3.5.3` trên cụm Docker của Host.

### Bước 1: Clone repo, chuyển sang nhánh tích hợp V4.0 và mở phiếu task
```bash
git clone https://github.com/huavinhkhang0405/pecision_agriculture.git
cd pecision_agriculture
git checkout feat/v4-lean-lakehouse
git pull origin feat/v4-lean-lakehouse
```
*(Sau bước này, mở phiếu task của bạn tại `v4/docs/sprint1/` và đọc kỹ mục **INPUT – OUTPUT – Cổng Nghiệm thu** trước khi code).*

### Bước 2: Tạo nhánh làm việc riêng cho Sprint 1 theo đúng quy ước
```bash
# Chọn đúng lệnh theo vai trò của bạn:
git checkout -b feat/s1-tv2-contract-sim      # Dành cho TV2
git checkout -b feat/s1-tv3-streaming-state   # Dành cho TV3
git checkout -b feat/s1-tv4-ml-era5           # Dành cho TV4
git checkout -b feat/s1-tv5-pg-grafana-qa     # Dành cho TV5
```

### Bước 3: Khởi tạo môi trường ảo Python 3.11 (`.venv_v4`)
```bash
python3.11 -m venv .venv_v4

# Kích hoạt môi trường ảo:
# - Windows PowerShell: .\.venv_v4\Scripts\Activate.ps1
# - macOS / Linux / WSL2: source .venv_v4/bin/activate

pip install --upgrade pip pytest pyyaml jsonschema pandas==2.2.3 pyarrow==16.1.0 numpy==1.26.4
```

### Bước 4: Chuẩn bị bổ sung theo vai trò
- **TV5**: Cài thêm Docker nhẹ (hoặc PostgreSQL 16 + Grafana local) để test SQL schema/partition và dashboard độc lập trước khi tích hợp lên cụm Host.

---

## 6. Quy định & Kỷ luật Làm việc Bắt buộc

1. **100% Công việc & Sprint thực hiện qua GitHub**:
   - Mọi tác vụ, lỗi phát sinh, quyết định kỹ thuật và nghiệm thu theo từng Sprint đều phải được theo dõi công khai qua **GitHub Issues / Projects / Milestones** và **Pull Requests** (tuyệt đối không gửi code qua chat hoặc file nén).
   - Mỗi nhánh cá nhân / PR phải gắn với Issue tương ứng và liên kết trong mô tả PR bằng từ khóa `Closes #<số_issue>` (hoặc `Refs #<số_issue>`).
   - Toàn bộ trao đổi review code, yêu cầu chỉnh sửa và xác nhận hoàn thành Sprint được ghi nhận trực tiếp trên GitHub PR/Issue.
2. **Khóa phạm vi (`CODEOWNERS` Scope)**:
   - **TUYỆT ĐỐI KHÔNG** sửa bất kỳ file nào ngoài thư mục/tệp thuộc `v4/` được gán trong [`.github/CODEOWNERS`](./.github/CODEOWNERS).
   - Không chạm mã nguồn, cấu hình hay test V1–V3 bên ngoài `v4/`.
3. **Quy trình Rebase & Pull Request**:
   - Không push trực tiếp lên `feat/v4-lean-lakehouse` hay `legacy/v3-angiang`.
   - Trước khi mở PR vào **sáng Thứ 5** hằng tuần, bắt buộc đồng bộ và chạy kiểm thử cục bộ:
     ```bash
     git fetch origin
     git rebase origin/feat/v4-lean-lakehouse
     pytest
     ```
   - Mọi PR phải điền đầy đủ checklist theo [`.github/pull_request_template.md`](./.github/pull_request_template.md), đính kèm log `pytest` pass 100%, và chờ TV1 + Code Owner phê duyệt.
4. **Chống 3 sự cố kinh điển (Git Hygiene)**:
   - **Không đẩy file nặng hoặc bí mật**: `.gitignore` đã chặn `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`, `.venv_v4/`, `v4/data/`, `v4/volumes/`. Không dùng `git add -f` để vượt rào.
   - **Giữ chuẩn xuống dòng `LF`**: [`.gitattributes`](./.gitattributes) đã ép `eol=lf` cho `.sh`, `.py`, `.sql`, `.yml`, `.yaml`, `.json`, `.xml`, `Dockerfile*`. Không tắt rule này trên Windows để tránh lỗi `/bin/bash^M: bad interpreter` trong container Linux.
   - **Tránh xung đột merge**: Không tạo thêm thư mục tùy tiện bên ngoài cấu trúc `v4/` đã chốt.

---

## 7. Tiêu chí Nghiệm thu Sprint 0 (Definition of Done) & Kế hoạch Đầu Sprint 1

Sprint 0 chỉ chính thức **ĐÓNG (PASS)** khi toàn bộ 6 hạng mục sau hoàn tất:

| # | Hạng mục nghiệm thu Sprint 0 | Cách kiểm chứng |
| --- | --- | --- |
| 1 | Hạ tầng Host sẵn sàng | Ổ `C:` trống `≥ 30 GB`, WSL2 `6.3 GiB`, Docker chạy ổn định |
| 2 | Đóng băng V1–V3 trên Remote | Có tag `v3.0-legacy` và nhánh `legacy/v3-angiang` đã khóa trên GitHub |
| 3 | Khung `v4/` & Kỷ luật Repo | Đã push cây `v4/`, `.gitignore`, `.gitattributes`, `CODEOWNERS`, PR template và `README.md` lên `feat/v4-lean-lakehouse` |
| 4 | Bảo vệ nhánh & Phân quyền | 4 thành viên đã accept Collaborator (quyền `Write`); bật PR-only cho `feat/v4-lean-lakehouse` và lock `legacy/v3-angiang` |
| 5 | Xác nhận Onboarding 4/4 thành viên | TV2–TV5 clone thành công, tạo nhánh Sprint 1 và kích hoạt được `.venv_v4` (Python 3.11) |
| 6 | Chốt lịch 2 giờ đầu Sprint 1 | Thống nhất **TV2, TV4, TV5** push **3 tệp hợp đồng mẫu** vào `v4/tests/fixtures/` ngay trong 2 giờ đầu Sprint 1 |
