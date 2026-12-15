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
└── docs/                             # Tài liệu vận hành & báo cáo kiểm thử V4.0 (TV5)
```
