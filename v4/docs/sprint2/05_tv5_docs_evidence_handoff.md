# Phiếu Nhiệm vụ Sprint 2 — TV5 (`@honguyenlinhchise-beep`): Tài liệu, Bằng chứng PoC & Đồng bộ GitHub

- **Người nhận việc**: TV5 (`@honguyenlinhchise-beep`)
- **Vai trò**: Docs, QA Evidence & GitHub Sync (**No-Code, No-Docker**)
- **Mục tiêu Sprint 2**: Chốt bằng chứng PoC P1 từ Sprint 1, cập nhật `tuning_changelog.md` khớp 100% cấu hình thực tế trên Host, chuyển đổi bộ tài liệu QA từ Google Sheets của TV4 sang Markdown trong `v4/docs/sprint2/` kèm `Co-authored-by:`, và tổng hợp báo cáo bằng chứng **PoC P2–P4** ở Gate 2C.

---

## 0. Hướng dẫn nhập môn GitHub cho thành viên mới (No-Docker, No-Code)

TV5 **không** cần cài Docker, Spark, Kafka hay sửa bất kỳ tệp code Python/SQL nào. Chỉ cần thực hiện theo 3 bước sau:

### Bước 1: Chấp nhận lời mời vào Repository (BẮT BUỘC LÀM ĐẦU TIÊN)
1. Kiểm tra email (hoặc thông báo trên GitHub) với đúng tài khoản **`@honguyenlinhchise-beep`** (đã được khai báo trong `.github/CODEOWNERS`).
2. Bấm nút **Accept invitation** để trở thành Collaborator chính thức của repository `huavinhkhang0405/pecision_agriculture`.

### Bước 2: Chọn 1 trong 2 cách nộp bài đều được

#### Cách A — Nộp trực tiếp trên trình duyệt Web GitHub (Khuyên dùng, không cần cài Git)
1. Mở repository trên GitHub, chuyển nhánh đang xem sang **`feat/v4-lean-lakehouse`** (nút chọn nhánh góc trên bên trái).
2. Đi tới thư mục `v4/docs/` (hoặc `v4/docs/sprint1/`, `v4/docs/sprint2/`).
3. Bấm **Add file → Create new file** (hoặc **Upload files**):
   - Gõ tên tệp mới (ví dụ `tuning_changelog.md` hoặc `sprint2/test_matrix_p4.md`), dán nội dung Markdown vào.
   - Ở khung **Commit changes** bên dưới:
     - Nhập Commit message rõ ràng (nếu nộp bài hộ TV4, thêm dòng `Co-authored-by: Tên TV4 <email-TV4>` ở cuối phần Extended description).
     - Chọn tùy chọn thứ hai: **"Create a new branch for this commit and start a pull request"** → đặt tên nhánh là **`docs/s2-tv5-evidence-changelog`**.
   - Bấm **Propose changes → Create pull request** (đảm bảo đích PR là **`base: feat/v4-lean-lakehouse`**).
4. Nếu cần nộp thêm nhiều file vào cùng PR đó, mở đúng nhánh `docs/s2-tv5-evidence-changelog` trên web và lặp lại thao tác **Add file** trước khi merge.

#### Cách B — Nộp qua Git CLI (Nếu đã cài Git trên máy)
```bash
git fetch origin --prune
git checkout feat/v4-lean-lakehouse && git pull --ff-only origin feat/v4-lean-lakehouse
git checkout -b docs/s2-tv5-evidence-changelog
# Tạo/chỉnh sửa các file .md trong v4/docs/
git add v4/docs/
git commit -m "docs(s2): add Sprint 1 evidence, tuning changelog, and QA docs"
git push -u origin docs/s2-tv5-evidence-changelog
```
Sau đó lên GitHub bấm **Compare & pull request** vào nhánh **`feat/v4-lean-lakehouse`**.

### Bước 3: Luật an toàn khi mở PR
- **Chỉ tạo/sửa file trong `v4/docs/`** (`v4/docs/sprint1/`, `v4/docs/sprint2/`, `v4/docs/tuning_changelog.md`). Tuyệt đối không sửa `.github/`, `v4/src/`, `v4/sql/`, `v4/configs/`.
- Không upload file `.parquet`, `.nc`, `.joblib`, `.jar`, `.env`.
- Sau khi tạo PR, đợi khoảng 1–2 phút cho **2 check CI xanh** (`Boundary, Syntax, Config & Unit Tests` và `PostgreSQL Schema & Compose Config Smoke`), sau đó nhắn báo **TV1 (`@huavinhkhang0405`)** duyệt và Merge.

---

## 1. Phạm vi CODEOWNERS

- `/v4/docs/` (`@huavinhkhang0405` `@honguyenlinhchise-beep`)
- `/v4/docs/sprint1/` (`@huavinhkhang0405` `@honguyenlinhchise-beep`)
- `/v4/docs/sprint2/` (`@huavinhkhang0405` `@honguyenlinhchise-beep`)

---

## 2. Đặc tả I-O-V (4 Đầu việc bàn giao)

### 2.1. Đầu việc 5.1 (Gate 2B) — Chốt `v4/docs/sprint1/p1_verification_evidence.md`
- **INPUT**: Nhật ký chạy `python3 v4/tests/poc/test_p1_ram_oom_maint.py`, kết quả `docker stats --no-stream`, `docker inspect` (`OOMKilled=false`), log SIGUSR1 `maint_worker` và các commit sửa lỗi Gate 1C (`3503b5d`, `9547256`) từ TV1.
- **OUTPUT**: Tệp `v4/docs/sprint1/p1_verification_evidence.md` ghi rõ:
  - Môi trường Host thử nghiệm & tag mốc `s1-poc-p1-verified` (`9547256`).
  - Bảng trạng thái 7 container (`v4-kafka`, `v4-spark-master`, `v4-spark-driver`, `v4-spark-worker-1`, `v4-spark-worker-2`, `v4-postgres`, `v4-grafana`), xác nhận `OOMKilled=false` 100%, tổng dung lượng đĩa `< 5.5 GB`, Kafka log segment `32 MB`.
  - Bằng chứng `maint` chạy trên `spark.newSession()` (`shuffle.partitions=32`) khi kích hoạt `SIGUSR1` mà không treo Q1.
- **VERIFICATION**: Khớp số liệu log thực tế của TV1; không chứa thông tin nhạy cảm `.env`.

### 2.2. Đầu việc 5.2 (Gate 2B) — Cập nhật `v4/docs/tuning_changelog.md`
- **INPUT**: Cấu hình thực tế đang chạy ổn định sau Gate 1C trong `v4/docker-compose.yml`, `v4/src/streaming/app.py`, `v4/src/streaming/maint_worker.py`, và cấu hình `.wslconfig` trên Host của TV1.
- **OUTPUT**: Tệp `v4/docs/tuning_changelog.md` ghi nhận chính xác lịch sử tinh chỉnh hiệu năng/RAM với **đủ 7 thông số thực tế sau**:
  1. **WSL2 `.wslconfig` memory limit**: **`6.5 GB`** *(giữ cụm Docker + Host vận hành ổn định không thrash swap)*.
  2. **Q1 trigger interval (`Q1_TRIGGER_INTERVAL`)**: **`1.5s`** (`"1.5 seconds"` trong `app.py` / `docker-compose.yml`).
  3. **Q3 `maxBytesPerTrigger` (`Q3_MAX_BYTES_PER_TRIGGER`)**: **`8m`** (giới hạn lưu lượng mỗi micro-batch từ Delta Bronze sang Silver).
  4. **State Store**: **`RocksDBStateStoreProvider`** kèm `rocksdb.compactOnCommit=true`.
  5. **PostgreSQL 16 host port**: **`5433`** (`5433:5432` trong `v4/docker-compose.yml`).
  6. **Kafka log segment**: **`32 MB`** (`KAFKA_LOG_SEGMENT_BYTES=33554432`, `segment.bytes=33554432`).
  7. **VACUUM parallelism cap trên `maint_spark`**: `spark.sql.shuffle.partitions=32`, `spark.sql.sources.parallelPartitionDiscovery.parallelism=8`, `spark.databricks.delta.vacuum.parallelDelete.enabled=false` (bản vá Gate 1C `9547256` chống tràn executor `512m` khi chạy VACUUM).
- **VERIFICATION**: TV1 kiểm tra chéo 7/7 giá trị khớp 100% với code/compose hiện hành.

### 2.3. Đầu việc 5.3 (Gate 2B) — Đồng bộ 2 Tab Google Sheets của TV4 sang Markdown
- **INPUT**: Nội dung Tab 1 (`Test_Matrix_P4`) và Tab 2 (`Test_Plan_P2_P3_DLQ`) từ TV4 trên Google Sheets dùng chung.
- **OUTPUT**:
  - `v4/docs/sprint2/test_matrix_p4.md` *(ưu tiên đồng bộ ngay sau khi TV4 hoàn tất trong 24h đầu để TV2/TV3 tham chiếu trên repo)*.
  - `v4/docs/sprint2/test_plan_p2_p3_dlq.md` *(trước Gate 2B)*.
  - **BẮT BUỘC** ghi nhận công sức đồng tác giả trong commit message bằng dòng:
    ```text
    Co-authored-by: <Ten-TV4> <email-TV4>
    ```
- **VERIFICATION**: Bảng Markdown không vỡ định dạng, giữ nguyên đầy đủ số ca biên định lượng (>= 12 ca P4, >= 8 ca DLQ) và mã lỗi khớp `contract_validator.py`.

### 2.4. Đầu việc 5.4 (Gate 2C) — Tổng hợp `v4/docs/sprint2/p2_p3_p4_evidence.md` & `qa_execution_report_s2.md`
- **INPUT**: Log chạy PoC P2, P3, P4 từ TV1 + Tab 3 (`QA_Execution_S2`) đã ký xác nhận từ TV4.
- **OUTPUT**:
  - `v4/docs/sprint2/qa_execution_report_s2.md` *(chuyển từ Tab 3 của TV4 kèm `Co-authored-by:`)*.
  - `v4/docs/sprint2/p2_p3_p4_evidence.md`: Tổng hợp ảnh chụp / log / bảng số liệu thực đo gồm:
    - **PoC P2**: biểu đồ/bảng xả lag burst 60k–100k+ bản tin, RAM `docker stats`, `OOMKilled=false`.
    - **PoC P3**: log lệnh `SIGKILL`, truy vấn SQL chứng minh **0 bản ghi trùng** trong `realtime_decisions` & Delta Silver, phục hồi state từ checkpoint.
    - **PoC P4**: bảng phân vị độ trễ **$p_{50}$ / $p_{95}$ ($< 5\text{s}$) / $p_{99}$**, log kiểm chứng late events 10–90s, ring buffer 72h, khoảng lặng 96h, và fail-safe `valve_command = 'OFF'` sau > 60s.
- **VERIFICATION**: CI xanh khi mở PR, TV1 & TV4 xác nhận đủ bằng chứng trước khi đóng Sprint 2.
