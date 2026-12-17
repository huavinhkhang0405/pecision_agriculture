# Sprint 2 Master Plan — V4.0 Lean Edition (PoC P2, P3, P4)

- **Chế độ**: Kế hoạch triển khai & Cổng nghiệm thu I-O-V cho **Sprint 2**
- **Mục tiêu cốt lõi**: Đóng gói đầy đủ năng lực Streaming chịu tải, phục hồi sau sự cố và độ chính xác logic nông học theo **3 bài kiểm thử PoC**:
  1. **PoC P2 (Burst & Backpressure Drain)**: Bơm dồn **60.000–100.000+ bản tin** (burst) tạo độ trễ (lag) trên Kafka `sensor_data`, kiểm chứng Spark Structured Streaming tiêu hóa hết lag ổn định trong ngân sách RAM WSL2 (`OOMKilled=false`), `Q2` cô lập DLQ 1 đầu mối + `.coalesce(1)`, `Q3` điều tiết `maxBytesPerTrigger=8m`.
  2. **PoC P3 (SIGKILL Idempotency)**: Giết nóng container `v4-spark-driver` (hoặc worker) bằng `SIGKILL` giữa lúc đang chạy tải, khởi động lại từ RocksDB/Delta checkpoints và xác minh tính lũy đẳng (**0 bản ghi trùng** trong `realtime_decisions` theo khóa `(event_uuid, event_time)`, `station_current_status` nhất quán không lỗi `CardinalityViolation`, Delta Silver không nhân bản `event_uuid`).
  3. **PoC P4 (Steady-State Latency, Late Events & 72h Ring Buffer)**: Chạy ổn định ở nhịp steady-state với độ trễ đầu-cuối **$p_{95} < 5\text{s}$**, xử lý đúng bản tin trễ **10–90 giây** (không reset oan bộ đếm `k_on`/`k_off`), chuẩn xác cửa sổ trượt **72 giờ** (`ec_e_72h`), xử lý khoảng lặng **96 giờ** (xóa sạch ring buffer hết hạn), và kích hoạt fail-safe `valve_command = 'OFF'` sau **> 60 giây** mất tín hiệu.
- **Mốc nền (Baseline)**: Nhánh `feat/v4-lean-lakehouse` tại commit **`399c803`** (sau tag `s1-poc-p1-verified` / `9547256` đã nghiệm thu Gate 1C & PoC P1).
- **Phạm vi khu vực & dữ liệu (KHÓA CỨNG)**: Giữ nguyên lưới **An Giang – Đồng Tháp** (`42` ô thí điểm `CELL_000`–`CELL_041`, `500` trạm `STN_001`–`STN_500`, dữ liệu ERA5-Land `data/processed/{train,val,test}.parquet`). Không tải lại Copernicus CDS sang Bến Tre – Trà Vinh; không commit `.jar`, `.nc`, `.parquet`, `.joblib`, `.env`.

---

## 1. Nhịp 3 Cổng Kiểm soát (Gate 2A → Gate 2B → Gate 2C)

| Cổng | Trạng thái / Mốc | Hạng mục bắt buộc | Điều kiện PASS |
| --- | --- | --- | --- |
| **Gate 2A** | **ĐÃ HOÀN TẤT** (`399c803`) + **Giao sớm 24h đầu** | - TV1 đã chuẩn hóa `.github/CODEOWNERS` (bổ sung TV5 `@honguyenlinhchise-beep`), tạo khung `v4/docs/sprint1/` & `v4/docs/sprint2/`, phát hành bộ phiếu giao việc Sprint 2.<br>- **TV4 giao sớm `test_matrix_p4.md`** (qua Google Sheets → TV5 đồng bộ Markdown) trong 24h đầu để TV2 viết unit test và TV3 viết bộ tiêm kịch bản. | Commit `399c803` trên `feat/v4-lean-lakehouse` + `test_matrix_p4.md` đủ >= 12 ca biên định lượng. |
| **Gate 2B** | **PR Freeze (Code + Docs)** | - TV2 mở PR từ `feat/s2-tv2-state-machine` (unit tests + hoàn thiện Q1/Q2/Q3/state machine theo `test_matrix_p4.md`).<br>- TV3 mở PR từ `feat/s2-tv3-sim-ml` (Simulator 5 chế độ P2–P4 + khung walk-forward ML `Persistence` vs `Ridge` + tests).<br>- TV5 mở PR từ `docs/s2-tv5-evidence-changelog` (chốt bằng chứng P1, cập nhật `tuning_changelog.md`, chuyển `test_matrix_p4.md` & `test_plan_p2_p3_dlq.md` từ TV4 kèm `Co-authored-by:`). | 100% CI `.github/workflows/v4-ci.yml` **XANH** (`ruff`, JSON/YAML, `pytest`, SQL/Compose) + TV1 (`@huavinhkhang0405`) review logic & approve merge vào `feat/v4-lean-lakehouse`. |
| **Gate 2C** | **Host PoC P2–P4 & Evidence Archive** | - TV1 chạy thực nghiệm PoC P2, P3, P4 trên cụm Docker Host (WSL2 `6.5 GB`, `app.py` + simulator TV3).<br>- TV4 đối chiếu trực tiếp kết quả thực đo với `test_matrix_p4.md` và `test_plan_p2_p3_dlq.md`, xuất `qa_execution_report_s2.md`.<br>- TV5 tổng hợp `p2_p3_p4_evidence.md` (log, ảnh, bảng RAM/lag/SIGKILL/$p_{50}/p_{95}/p_{99}$). | PoC P2–P4 đạt 100% tiêu chí PASS, QA ký xác nhận (sign-off), lưu trữ đầy đủ evidence trong `v4/docs/sprint2/`. |

---

## 2. Phân công Sở hữu Nhóm (Team Ownership & Git Scope)

| Thành viên | Vai trò | GitHub Handle | Nhánh làm việc Sprint 2 | Phạm vi sở hữu chính |
| --- | --- | --- | --- | --- |
| **TV1** | Tech Lead / Host Infra & PoC Integration | `@huavinhkhang0405` | `docs/s2-tv1-task-handoff` / `feat/v4-lean-lakehouse` | `.github/`, `v4/docker-compose.yml`, `v4/sql/`, `v4/src/streaming/app.py`, `v4/tests/poc/`, điều phối & chạy PoC P2–P4 trên Host. |
| **TV2** | Streaming Core & State Machine Dev | `@Ngocc508` | `feat/s2-tv2-state-machine` | `v4/configs/schemas/`, `v4/configs/v4_contract.yaml`, `v4/configs/agronomic_angiang_dongthap.yaml`, `v4/src/streaming/{contract_validator,state_machine_core,q1_fast_path,q2_bronze_dlq,q3_silver,maint_worker}.py`, `v4/tests/unit/`. |
| **TV3** | Simulator & Batch ML Dev | `@BachVy` | `feat/s2-tv3-sim-ml` | `v4/configs/stations_500.yaml`, `v4/src/simulator/`, `v4/src/ml_batch/`, `v4/tests/fixtures/`, `v4/tests/unit/`. |
| **TV4** | Pure QA Tester (No-Docker, No-SQL, No-Git) | *(Google Sheets → bàn giao qua TV5)* | Không dùng nhánh riêng | Tab `Test_Matrix_P4`, `Test_Plan_P2_P3_DLQ`, `QA_Execution_S2` trên Google Sheets dùng chung; ký QA Gate 2C. |
| **TV5** | Docs, QA Evidence & GitHub Sync (No-Code) | `@honguyenlinhchise-beep` | `docs/s2-tv5-evidence-changelog` (hoặc Web PR) | `v4/docs/sprint1/p1_verification_evidence.md`, `v4/docs/tuning_changelog.md`, đồng bộ `v4/docs/sprint2/test_matrix_p4.md`, `test_plan_p2_p3_dlq.md`, `qa_execution_report_s2.md`, `p2_p3_p4_evidence.md`. |

---

## 3. Sơ đồ Phụ thuộc & Luồng Bàn giao (Dependency Map)

```mermaid
flowchart LR
    G2A["Gate 2A: feat/v4-lean-lakehouse @ 399c803"] --> TV4_M["TV4: Tab Test_Matrix_P4 (trong 24h đầu)"]
    G2A --> TV4_P["TV4: Tab Test_Plan_P2_P3_DLQ"]
    TV4_M --> TV5_SYNC["TV5: Đồng bộ Markdown + Co-authored-by"]
    TV4_P --> TV5_SYNC

    TV4_M -->|"Ca biên định lượng -> Unit tests"| TV2["TV2 (@Ngocc508): State Machine + Q1/Q2/Q3"]
    TV4_M -->|"Kịch bản mặn, trễ, gap 96h -> Injectors"| TV3["TV3 (@BachVy): Simulator 5 chế độ + ML Walk-Forward"]

    G2A -->|"Bản vá Gate 1C (app.py, q2, q3, maint)"| TV2
    G2A -->|"Baseline ERA5 Parquet An Giang–Đồng Tháp"| TV3

    TV2 --> G2B["Gate 2B: PR Freeze + CI Xanh + TV1 Review"]
    TV3 --> G2B
    TV5_SYNC --> G2B

    G2B --> POC["Gate 2C: TV1 chạy PoC P2, P3, P4 trên Host"]
    POC --> QA_SIGN["TV4 đối chiếu & QA Sign-off"]
    POC --> EVD["TV5 chốt p2_p3_p4_evidence.md"]
    QA_SIGN --> EVD
```

---

## 4. Ràng buộc Kỹ thuật Bắt buộc (Toàn đội tuân thủ)

1. **Giữ nguyên các bản vá Gate 1C**: Không được làm mất logic khởi tạo bảng Delta Bronze **11 cột** (`ensure_bronze_delta_table` trong `q2_bronze_dlq.py` / `q3_silver.py`), giới hạn fan-out VACUUM trên `maint_spark` (`spark.sql.sources.parallelPartitionDiscovery.parallelism=8`, `spark.databricks.delta.vacuum.parallelDelete.enabled=false`), và chữ ký 4 hàm hook mà `v4/src/streaming/app.py` gọi vào (`start_q1_fast_path`, `start_q2_bronze_dlq`, `start_q3_silver`, `run_maint_cycle`).
2. **Bảo toàn biên giới CI (`.github/workflows/v4-ci.yml`)**: Chỉ sửa trong `v4/` (và đúng phạm vi CODEOWNERS của mình), chạy `ruff check --select E9,F63,F7,F82 v4/src v4/tests` và `pytest -q v4/tests/ --ignore=v4/tests/poc` trên **Python 3.11**.
3. **Danh mục tài liệu Sprint 2 trong `v4/docs/sprint2/`**:
   - `00_sprint2_master_plan.md` *(tệp này)*
   - `02_tv2_state_machine_handoff.md` *(TV2 — `@Ngocc508`)*
   - `03_tv3_simulator_ml_handoff.md` *(TV3 — `@BachVy`)*
   - `04_tv4_qa_tester_handoff.md` *(TV4 — Pure QA)*
   - `05_tv5_docs_evidence_handoff.md` *(TV5 — `@honguyenlinhchise-beep`)*
