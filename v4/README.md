# V4.0 Lean Edition (`v4/`)

Thư mục cô lập toàn bộ mã nguồn, hạ tầng Docker, cấu hình, SQL, Grafana và kiểm thử cho phiên bản **V4.0 Lean Edition** (khu vực Bến Tre – Trà Vinh, 500 trạm).

Xem hướng dẫn onboarding, quy tắc nhánh Git và kỷ luật nhóm đầy đủ tại [`../README.md`](../README.md).

## Cấu trúc Thư mục & Phân quyền

```text
v4/
├── opt/jars/                         # 6 JARs Spark/Delta/Kafka/Postgres (KHÔNG commit .jar lên Git)
├── configs/
│   └── schemas/                      # JSON Schemas & hợp đồng dữ liệu (TV2)
├── sql/                              # DDL PostgreSQL 16, partition & views (TV5)
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/              # Auto-provisioning datasource (TV5)
│   │   └── dashboards/               # Auto-provisioning dashboard provider (TV5)
│   └── dashboards/                   # JSON dashboards Grafana (TV5)
├── src/
│   ├── simulator/                    # IoT Telemetry Generator & Kafka Producer (TV2)
│   ├── streaming/                    # Spark App (TV1), Contract Validator (TV2), Q1/Q2/Q3/Maint (TV3)
│   └── ml_batch/                     # ERA5-Land crawler/preprocessor & Batch ML scikit-learn (TV4)
├── scripts/                          # Script vận hành hạ tầng & khởi chạy cụm (TV1)
├── tests/
│   ├── fixtures/                     # 3 tệp hợp đồng mẫu (TV2, TV4, TV5 push đầu Sprint 1)
│   └── poc/                          # Bộ test kiểm chứng PoC & E2E (TV5)
└── docs/
    ├── sprint1/                      # Kế hoạch Sprint 1 & Phiếu I-O-V cho TV1–TV5
    └── tuning_changelog.md           # Nhật ký benchmark & tinh chỉnh cụm (TV5)
```

## Xem Task & Phiếu Giao việc Sprint 1

- **Kế hoạch tổng thể & sơ đồ phụ thuộc:** [`docs/sprint1/00_sprint1_master_plan.md`](./docs/sprint1/00_sprint1_master_plan.md)
- **TV1** (`feat/s1-tv1-host-infra`): [`docs/sprint1/01_tv1_host_infra.md`](./docs/sprint1/01_tv1_host_infra.md)
- **TV2** (`feat/s1-tv2-contract-sim`): [`docs/sprint1/02_tv2_contract_sim.md`](./docs/sprint1/02_tv2_contract_sim.md)
- **TV3** (`feat/s1-tv3-streaming-state`): [`docs/sprint1/03_tv3_streaming_state.md`](./docs/sprint1/03_tv3_streaming_state.md)
- **TV4** (`feat/s1-tv4-ml-era5`): [`docs/sprint1/04_tv4_ml_era5.md`](./docs/sprint1/04_tv4_ml_era5.md)
- **TV5** (`feat/s1-tv5-pg-grafana-qa`): [`docs/sprint1/05_tv5_pg_grafana_qa.md`](./docs/sprint1/05_tv5_pg_grafana_qa.md)
