# V4.0 Lean Edition (`v4/`)

Thư mục cô lập toàn bộ mã nguồn, hạ tầng Docker, cấu hình, SQL, Grafana và kiểm thử cho phiên bản **V4.0 Lean Edition** — hệ thống Lakehouse hỗ trợ quyết định tưới tiêu tiệm cận thời gian thực cho vùng trồng lúa **An Giang – Đồng Tháp** (`116` ô đất liền, `42` ô thí điểm `CELL_000`–`CELL_041`, `500` trạm bơm ảo, kết hợp kịch bản `EC_w` cực đoan và tập ERA5-Land `2018–2025` có sẵn).

Xem hướng dẫn onboarding, quy tắc nhánh Git và kỷ luật nhóm đầy đủ tại [`../README.md`](../README.md).

## Cấu trúc Thư mục & Phân quyền Sprint 1 (3 Core Devs)

```text
v4/
├── opt/jars/                         # 6 JARs offline Spark/Delta/Kafka (KHÔNG commit .jar lên Git) — TV1
├── configs/
│   ├── fairscheduler.xml             # FairScheduler pools (fast, ingest_silver, maint) — TV1
│   ├── v4_contract.yaml              # Hợp đồng LogAppendTime, [-24h, +5s], Q2 DLQ, Debouncing — TV2
│   ├── agronomic_angiang_dongthap.yaml # Thông số đất phù sa/phèn OM5451 + ngưỡng EC_w — TV2
│   ├── stations_500.yaml             # 500 trạm bơm ảo gắn 42 ô An Giang – Đồng Tháp — TV3
│   └── schemas/                      # telemetry.v4.json, dlq_record.v4.json — TV2
├── sql/                              # 01_init_schema.sql (phân vùng động D-2..D+7, valve_command) — TV1
├── grafana/                          # Provisioning & Dashboard (TV4/TV5 triển khai từ Sprint 2–4)
├── src/
│   ├── simulator/                    # kafka_telemetry_sim.py (50 msg/s, EC_w, --dry-run) — TV3
│   ├── streaming/                    # app.py (TV1); validator, state_machine_core, Q1/Q2/Q3, maint (TV2)
│   └── ml_batch/                     # fao56_et0.py, metrics.py, era5_angiang_loader.py — TV3
├── scripts/                          # download_jars.sh & script hạ tầng Host — TV1
├── tests/
│   ├── fixtures/                     # sample_telemetry.jsonl & mock forecasts UTC+7 — TV3
│   ├── unit/                         # Unit tests độc lập trên Python 3.11 (TV2 & TV3)
│   └── poc/                          # test_p1_ram_oom_maint.py (Gate 1C trên Host TV1)
└── docs/
    └── sprint1/                      # Kế hoạch Sprint 1 & Phiếu I-O-V cho 3 Core Devs
```

## Xem Task & Phiếu Giao việc Sprint 1

- **Kế hoạch tổng thể & sơ đồ phụ thuộc:** [`docs/sprint1/00_sprint1_master_plan.md`](./docs/sprint1/00_sprint1_master_plan.md)
- **TV1** (`feat/v4-lean-lakehouse` — Host Infra, CI, PG16 & `app.py`): [`docs/sprint1/01_tv1_host_infra.md`](./docs/sprint1/01_tv1_host_infra.md)
- **TV2** (`feat/s1-tv2-contract-streaming` — Data Contract v4, State Machine Core & Streaming): [`docs/sprint1/02_tv2_contract_streaming.md`](./docs/sprint1/02_tv2_contract_streaming.md)
- **TV3** (`feat/s1-tv3-sim-ml` — Simulator 500 Trạm & Batch ML Foundation): [`docs/sprint1/03_tv3_sim_ml.md`](./docs/sprint1/03_tv3_sim_ml.md)
