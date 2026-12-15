# Phase 3: Thẩm định Tính Khả thi Kỹ thuật & Rủi ro Hệ thống V4.0 (Read-Only)

- **Ngày thẩm định**: `2026-12-15` | **Chế độ**: Chỉ đọc (Read-only — không sửa mã nguồn, không dựng container)
- **Vai trò**: Kỹ sư Hiệu năng & Kiến trúc Hệ thống Phân tán
- **Tài liệu đối chiếu trực tiếp**:
  - Hạ tầng thực tế: [`docs/v4_audit/01_hardware_env_audit.md`](./01_hardware_env_audit.md)
  - Kiểm kê mã nguồn: [`docs/v4_audit/02_codebase_gap_analysis.md`](./02_codebase_gap_analysis.md)
  - Đặc tả mục tiêu: `reports/De_xuat_do_an_v4.docx` (V4.0 Lean Edition)
  - Tệp phụ thuộc hiện hữu: `requirements.txt`, `docker-compose.lite.yml`, `java-dl4j/pom.xml`, `configs/kafka_topics.yaml`, `configs/state_contract.yaml`

> **Kết luận điều hành (Executive Verdict): `CONDITIONAL_GO_WITH_REDESIGN_CONTROLS`**
>
> Ở cấp độ mô hình kiến trúc, V4.0 Lean Edition giải quyết đúng bài toán bất đồng bộ đa thang thời gian và có tư duy kỹ thuật chặt chẽ (`LogAppendTime`, 1 đầu mối DLQ, 1 Spark App tránh xung đột `_delta_log`, view `valve_command` fail-safe). Tuy nhiên, **hệ thống KHÔNG khả thi để triển khai ngay trên cấu hình hiện tại**: (1) máy host đang bị chặn cứng bởi ổ `C:` chỉ còn **`6.75 GB` trống** và `.wslconfig` đang kẹp **`memory=4GB`** (`3.8 GiB` thực nhận); (2) bản dự toán **`~5.10 GB RAM` & `< 5.5 GB đĩa`** của V4.0 đang bỏ sót một số chi phí ngầm quan trọng (Worker Daemon JVM, tiến trình Python trên Driver, bộ nhớ đệm Arrow/Netty/StateStore, kích thước image thực tế và `segment.bytes=1GB` mặc định của Kafka), dễ dẫn đến **OOMKilled**, **Head-of-Line Blocking** (trượt $p_{95} < 5\text{s}$), hoặc **vỡ trần đĩa** nếu không áp dụng các kiểm soát tinh chỉnh trước khi vào Phase 4.

---

## 1. Bảng Chấm điểm Tính Khả thi theo Phân hệ

| Phân hệ / Trụ cột | Điểm khả thi | Lý do kỹ thuật cốt lõi |
| --- | :---: | --- |
| **1. Cô lập Runtime & Dependency** (Docker Python 3.10/3.11 + `/opt/jars` vs. Host Python `3.14.4`) | **`HIGH`** *(trong Docker)* / **`LOW`** *(trên Host)* | Môi trường WSL2 `.venv` hiện tại chạy **Python `3.14.4`**, `numpy==2.5.3`, `pandas==3.0.5`, `pyarrow==25.0.1`, xung đột trực tiếp với PySpark `3.5.x` (hỗ trợ Python `3.8–3.11`) và Delta Lake `3.2.x`. Cô lập hoàn toàn cụm Streaming trong Docker image cố định (`python3.10/3.11`) + tải cứng `/opt/jars` giải quyết triệt để rủi ro này. |
| **2. Định cỡ RAM Cụm Docker** (trần `.wslconfig` `6 GB`, mục tiêu V4.0 `~5.10 GB`) | **`LOW`** *(cấu hình mặc định V4.0)* / **`MEDIUM`** *(sau tinh chỉnh)* | Thực tế trên `.wslconfig` `memory=6GB` chỉ còn `~5.8 GiB` khả dụng sau nhân WSL2, và chưa trừ `dockerd`/page cache (`~0.5–0.8 GB`) cùng các tiến trình WSL nền (`1.2 GiB` đang dùng lúc đo Phase 1). Dự toán `~5.10 GB` chưa tính đúng **Worker Daemon JVM** (`1g` mặc định nếu không ép `128m`), **Driver Python process** (`~150–300 MB`), và áp lực heap `-Xmx512m` khi Q1+Q2+Q3+`maint` chạy đồng thời. |
| **3. Năng lực CPU (`i7-1165G7` 4C/8T) & Cam kết $p_{95} < 5\text{s}$ @ 50 msg/s** | **`MEDIUM`** | Ở trạng thái ổn định không tranh chấp, chu kỳ Q1 (`2s`, ~100 bản ghi/lô) đạt $p_{95} \approx 2.8–4.1\text{s}$. Tuy nhiên toàn cụm chỉ có **2 slot CPU** (`spark.cores.max=2`) và `FAIR` scheduler của Spark **không trưng dụng (non-preemptive)**: khi Q2 (`.coalesce(1)`), Q3 (`maxBytesPerTrigger=16m`) hoặc `maint` (`32` tasks) chiếm giữ cả 2 slot > 2–3 giây, Q1 sẽ dính **Head-of-Line Blocking** làm nhảy $p_{95} > 5\text{s}$. |
| **4. State Machine (`applyInPandasWithState`)** (72h + Ma trận + trễ 10–90s + gap 120s) | **`MEDIUM`** | State cho 500 trạm chỉ khoảng `~0.5 MB` (Serialization Arrow IPC ~`150–400 ms`/vi lô), hoàn toàn khả thi về thông lượng. Rủi ro nằm ở lỗi logic/cài đặt: thiếu `kafka_offset` khi tie-break `dt == 0`, race condition hoặc cache vĩnh viễn trạng thái `UNKNOWN` khi đọc `forecasts/date=YYYY-MM-DD.json`, và phải tắt Watermark trên Q1 (`GroupStateTimeout.NoTimeout`) để tránh kẹt bộ nhớ hoặc rớt bản tin. |
| **5. Serving PostgreSQL 16** (`foreachBatch` 1 txn, `valve_command > 60s -> OFF`, phân vùng ngày + `DEFAULT`) | **`MEDIUM`** | Thiết kế lũy đẳng và fail-safe `> 60s -> OFF` ở tầng SQL rất chuẩn xác. Tuy nhiên có 3 bẫy gây lỗi PoC trực tiếp: (i) **`CardinalityViolation`** khi `UPSERT` `station_current_status` nếu 1 vi lô có ≥ 2 bản ghi cùng `station_id`; (ii) khóa **`ACCESS EXCLUSIVE`** khi `DROP/ATTACH PARTITION` làm treo Q1; (iii) **bẫy phân vùng `DEFAULT`** chặn tạo phân vùng ngày mới nếu có bản tin biên `-24h` rơi vào `DEFAULT`. |
| **6. Quản trị Lưu trữ (`< 5.5 GB`) & Ổ đĩa Host (`6.75 GB` trống)** | **`LOW`** | Trên hiện trạng ổ `C:` (`6.75 GB` trống / `98.5%` đầy, `.vhdx` non-sparse `45.73 GiB`), triển khai sẽ **`ENOSPC` ngay lúc pull image**. Ngay cả sau khi giải phóng ổ `C:`, tổng kích thước image thực tế (`~3.4–4.0 GB`) + cấu hình mặc định Kafka (`segment.bytes=1GB`) + Delta `VACUUM RETAIN 168 HOURS` (nhân đôi dữ liệu khi thử nghiệm dài) sẽ vượt `5.5 GB` nếu không ghim cấu hình lưu trữ PoC. |
| **7. Batch ML (`scikit-learn`) & Tách biệt `java-dl4j`** | **`HIGH`** | Tập ERA5-Land Bến Tre – Trà Vinh chỉ `~73–110 nghìn` dòng (`< 50 MB` Parquet). Chạy container Python `3.11` tách biệt, loại bỏ hoàn toàn `java-dl4j/` và dọn `.m2` (`2.2 GB`) giúp giải phóng đĩa và cắt toàn bộ xung đột JVM/ND4J. |

---

## 2. Đánh giá Chi tiết 4 Hạng mục Trọng tâm

### 2.1. Tương thích Runtime & Dependency (Rủi ro cao nếu không cô lập tuyệt đối)

#### A. Xung đột trực tiếp trên môi trường Host/WSL2 hiện tại
Kiểm tra thực tế môi trường `.venv` tại WSL2 Ubuntu cho thấy các phiên bản đang cài đặt quá mới so với hệ sinh thái Spark 3.5:
- **Host `.venv` đo được**: `Python 3.14.4` (GCC 15.2.0), `numpy==2.5.3`, `pandas==3.0.5`, `pyarrow==25.0.1`, `scikit-learn==1.9.1`.
- **Ma trận xung đột với PySpark `3.5.x` + Delta Lake `3.2.x`**:
  1. **Python `3.14.4` vs. PySpark `3.5.x`**: PySpark `3.5` chỉ hỗ trợ chính thức Python `3.8–3.11` (3.12 mới có bản vá ở các bản minor cuối). Trên Python `3.14`, `pyspark.cloudpickle` gặp lỗi serialize bytecode frame/code object khi gửi hàm `applyInPandasWithState` sang Python Worker.
  2. **`pandas 3.0.5` + `pyarrow 25.0.1` vs. `applyInPandasWithState`**: PySpark `3.5` yêu cầu `pandas < 2.3` và `pyarrow < 18` (`PyArrow >= 4.0.0`). Pandas `3.0` bật mặc định Copy-on-Write (CoW) và suy diễn kiểu chuỗi `str`/`ArrowDtype`, gây sai kiểu hoặc vỡ chuyển đổi `ArrowStreamSerializer` giữa JVM Executor và Python Worker (`Unsupported DataType` / `AttributeError`).
  3. **Driver–Executor Python Mismatch**: Nếu người dùng chạy `spark-submit` từ `.venv` (`3.14.4`) trên host đẩy vào Docker Worker (`3.10`/`3.11`), Spark sẽ chặn ngay lập tức bằng ngoại lệ `RuntimeError: Python in worker has different version ... than that in driver`.

#### B. Chiến lược cô lập trong Docker Image & Tải cứng `/opt/jars`
- **Kết luận**: Phải **cấm chạy `spark-submit` hoặc simulator phụ thuộc PySpark từ `.venv` host**. Toàn bộ `spark-master`, `spark-worker-1`, `spark-worker-2`, `spark-driver` (và có thể cả `ml-batch`/`simulator`) phải dùng chung một base Docker image đã ghim phiên bản:
  - Base image đề xuất: `apache/spark:3.5.3-python3` (kèm sẵn OpenJDK 17, Scala `2.12`, Python `3.10` hoặc `3.11`).
  - Ghim cứng `requirements-streaming.txt` trong Dockerfile:
    - `pyspark==3.5.3` (khớp exact với Spark runtime trong image), `delta-spark==3.2.1`
    - `pandas==2.2.3`, `pyarrow==16.1.0`, `numpy==1.26.4`
    - `psycopg2-binary==2.9.9`, `confluent-kafka==2.5.3` (hoặc `kafka-python-ng==2.2.2`), `pyyaml==6.0.2`, `jsonschema==4.23.0`.
- **Bộ JAR tải cứng trong `/opt/jars` (bắt buộc tải kèm đủ transitive JARs)**:
  Nhiều triển khai PoC thất bại ở bước offline vì chỉ tải 2 file `delta-spark` và `spark-sql-kafka` mà quên các JAR phụ thuộc bắc cầu. Với **Spark `3.5.3` / Scala `2.12` / Delta `3.2.1`**, thư mục `/opt/jars` (mount hoặc COPY vào `$SPARK_HOME/jars`) phải có đủ tối thiểu 6 JAR sau:
  1. `delta-spark_2.12-3.2.1.jar`
  2. `delta-storage-3.2.1.jar` *(rất hay bị thiếu khi không dùng `--packages`)*
  3. `spark-sql-kafka-0-10_2.12-3.5.3.jar`
  4. `spark-token-provider-kafka-0-10_2.12-3.5.3.jar` *(bắt buộc từ Spark 3.x)*
  5. `kafka-clients-3.4.1.jar`
  6. `commons-pool2-2.11.1.jar` *(bắt buộc cho Kafka consumer/producer pool trong Spark)*
  - *Lưu ý bổ sung*: Không dùng JDBC Postgres JAR nếu Q1 ghi trực tiếp bằng `psycopg2` từ Python Driver (`foreachBatch` sau `.collect()` hoặc từ worker); nếu dùng Spark JDBC thì mới cần thêm `postgresql-42.7.x.jar`. Ghi qua `psycopg2` trên Driver có lợi thế là tái sử dụng kết nối, kiểm soát transaction `ON CONFLICT DO NOTHING` + `UPSERT` chuẩn xác mà không cần Spark mở thêm JDBC connection pool từ các Executor.

#### C. Đánh giá xung đột với nhánh Java Maven cũ (`java-dl4j/pom.xml`)
Kiểm tra `java-dl4j/pom.xml` cho thấy nhiều xung đột nghiêm trọng nếu cố giữ song song hoặc tái sử dụng cho V4.0:
- `pom.xml` đang ghim **`spark.version = 3.5.0`** (`scala.binary.version = 2.12`), **không có `delta-spark`**; nếu ghép Delta `3.2.1` (biên dịch và kiểm thử chuẩn cho Spark `3.5.2+`) dễ phát sinh lỗi `NoSuchMethodError` ở tầng Catalyst/DSv2.
- Gói **`nd4j-native-platform:1.0.0-M2.1`** và `deeplearning4j-core` kéo theo hàng trăm MB thư viện native C++ (`javacpp`) và chiếm dụng mạnh bộ nhớ off-heap ngoài kiểm soát của `-Xmx`, hoàn toàn phá vỡ trần RAM `5.1 GB`.
- Xung đột logger: `pom.xml` khai báo **`slf4j-simple:2.0.9`** — khi thả vào runtime Spark `3.5` (vốn dùng Log4j2 + `log4j-slf4j2-impl`), JVM sẽ báo `SLF4J: Class path contains multiple SLF4J providers` và có thể nuốt log hoặc hỏng cấu hình log Spark.
- **Khuyến nghị dứt khoát**: Chấp thuận **AD-01 Phương án A** & **AD-03 Phương án A** — lưu trữ `java-dl4j/` ở nhánh cũ (không build/mount vào cụm V4.0) và giải phóng `~/.m2/repository` (`2.2 GB` đo được ở Phase 1).

---

### 2.2. Định cỡ RAM (~5.1 GB) & CPU (`i7-1165G7` 4C/8T) và Rủi ro OOM

#### A. Các khoản chi phí RAM bị bỏ sót trong bảng dự toán V4.0 (`~5.10 GB`)
Đối chiếu `Bảng 2` của V4.0 với cơ chế cấp phát bộ nhớ thực tế của Spark Standalone + PySpark + WSL2 cho thấy dự toán `~5.10 GB` đang **lạc quan quá mức (underestimated ~1.1–1.8 GB)**:

1. **Overhead của WSL2 & Docker Engine (chưa tính vào `5.10 GB`)**:
   - Khi đặt `.wslconfig` `memory=6GB`, nhân Linux của WSL2 thực nhận chỉ khoảng **`5.80–5.85 GiB`**.
   - Ở Phase 1, ngay khi chưa chạy Docker Desktop, Ubuntu WSL2 đã tiêu thụ **`1.2 GiB` RAM** (do `agy`, `node`, `cgc` nền). Cộng thêm `dockerd`/`containerd` + Linux page cache cho Shared Volume Delta (`~0.4–0.7 GB`), phần RAM thực sự còn lại cho các container chỉ khoảng **`4.5–5.0 GB`** nếu vẫn chạy công cụ nền trong cùng WSL2, hoặc **`~5.1–5.3 GB`** nếu tắt sạch tiến trình nền khác.
2. **Chi phí tiến trình kép/tam trong cụm Spark**:
   - **Mỗi Spark Worker (`× 2`) chạy 3 tiến trình, không phải 2**:
     - *(a) Spark Worker Daemon JVM*: Ảnh `apache/spark` mặc định dùng `SPARK_DAEMON_MEMORY=1g` nếu không ép biến môi trường! Tuy RSS thực tế lúc rỗi ~`120–180 MB`, nếu không khóa `SPARK_DAEMON_MEMORY=128m` nó vẫn có nguy cơ phình heap.
     - *(b) Executor JVM (`-Xmx512m`)*: Heap `512 MB` + Non-heap JVM (Metaspace `~90 MB`, CodeCache `~40 MB`, Thread stacks `~30 MB`, Direct/Netty off-heap cho Kafka/Arrow/Shuffle `~120–180 MB`) $\Rightarrow$ tổng RSS JVM Executor thực tế đạt **`750–830 MB`**, không phải `512 MB`.
     - *(c) Python Worker cho `applyInPandasWithState`*: Khởi tạo `pyspark` + `pandas` + `pyarrow` + `numpy` chiếm sẵn **`160–220 MB` RSS** ngay khi warm-up, và tăng lên **`250–350 MB`** khi giải tuần tự hóa Arrow batch và giữ bộ nhớ đệm.
     - $\Rightarrow$ Tổng 1 container Worker có thể chạm **`1.15–1.38 GB`** khi có tải, vượt nhẹ trần `1.25 GB` nếu `mem_limit` đặt cứng `1.25 GB` (gây **OOMKilled** ngay lập tức bởi cgroup).
   - **Spark Driver cũng chạy 2 tiến trình (`JVM` + `Python`)**:
     - Driver JVM (`-Xmx768m`) + Non-heap/Netty + cache metadata `_delta_log` của 4 bảng Delta (`bronze`, `silver`, `gold`, `daily_predictions`) $\approx$ **`950–1,080 MB` RSS**.
     - Tiến trình Python trên Driver (chạy `SparkSession`, Py4J, và `foreachBatch` để ghi PostgreSQL qua `psycopg2`) tiêu tốn thêm **`150–280 MB` RSS** (tăng vọt nếu `foreachBatch` gọi `.collect()` hoặc giữ dataframe lớn).
     - $\Rightarrow$ Tổng Driver thực tế là **`1.15–1.35 GB`** (vượt mức `1.10 GB` của Bảng 2).
3. **Xung đột Heap `-Xmx512m` bên trong Executor khi chạy đồng thời Q1 + Q2 + Q3 + `maint`**:
   - Với `spark.executor.cores=1` và `2` Workers, cùng một Executor JVM (`-Xmx512m`) phải gánh đồng thời:
     - **State Store trên JVM Heap (`HDFSBackedStateStoreProvider`)**: Lưu state của **Q1** (500 keys $\times$ mảng 72 ô) VÀ state của **Q3** (`dropDuplicatesWithinWatermark` 2 phút $\approx$ 6,000 UUIDs ở 50 msg/s hoặc 12,000–36,000 UUIDs khi xả burst + state cửa sổ tumbling `1m` `silver_sensor_1m`). Riêng snapshot delta files trong heap của `HDFSBackedStateStoreProvider` cho Q3 lúc xả burst 100k tin dễ chiếm **`120–200 MB` Heap**.
     - **Q2 `.persist()` + `.coalesce(1)` (10,000 bản ghi/30s)**: Gom 10,000 bản ghi JSON về **1 Executor duy nhất** (`.coalesce(1)`) trong `MEMORY_AND_DISK` cộng bộ đệm ghi Parquet (~`64–128 MB`).
     - **Q3 `maxBytesPerTrigger=16m`**: Giải nén 16 MB Parquet (tỷ lệ nén ~5–8×) tương đương **`80–130 MB`** dữ liệu thô trên heap/off-heap trong 1 vi lô.
     - **`maint` (`spark.newSession()`, `shuffle.partitions=32`)**: Dù `shuffle.partitions=32` chia nhỏ mỗi task shuffle, khi `OPTIMIZE` gom các tệp nhỏ thành tệp lớn (~128 MB) và `sensor_conflicts` quét toàn bộ ngày hôm qua (`~4.32M` dòng nếu chạy 24h ở 50 msg/s), Parquet writer buffer và shuffle read buffer sẽ tranh trực tiếp vùng Execution/Storage memory của `-Xmx512m` (`0.6 × 512 ≈ 307 MB` khả dụng trước khi spill/GC).
   - **Đánh giá rủi ro OOM**: Khi **Q2 `.coalesce(1)` + Q3 `16m` + `maint` `OPTIMIZE`** tình cờ rơi vào **cùng 1 Worker** (xác suất ~50% mỗi lần kích hoạt), khả năng **JVM Heap `512 MB` bị `GC Overhead Limit Exceeded` / `OutOfMemoryError: Java heap space` hoặc cgroup Worker `1.25 GB` bị `OOMKilled` là RẤT CAO**.

#### B. Phân tích CPU (`i7-1165G7` 4C/8T) & Nghẽn lập lịch `FAIR`
- CPU `i7-1165G7` có 4 nhân vật lý (8 luồng), xung boost tốt trên đơn nhân nhưng bị giới hạn nhiệt (TDP ~15–28W trên laptop mỏng nhẹ). Khi 8 container + WSL2 + Windows chạy cùng lúc ở 50 msg/s (và nhất là khi chạy burst 100k tin), toàn bộ 4 vCPU của WSL2 sẽ chạy ở mức 70–95%, dễ kích hoạt thermal throttling sau 10–15 phút.
- **Điểm nghẽn chí mạng ở Spark Scheduling**:
  - V4.0 cấu hình `spark.executor.cores=1`, `spark.cores.max=2` $\Rightarrow$ **toàn cụm Spark chỉ có đúng 2 task slot chạy song song**.
  - `spark.scheduler.mode=FAIR` của Spark **chỉ phân phối các task ĐANG CHỜ khi có slot trống, KHÔNG hỗ trợ trưng dụng (preemption)** task đang chạy!
  - Hệ quả: Nếu task `.coalesce(1)` của Q2 (kéo 10k dòng khi xả burst), task giải nén `16m` của Q3, và 1 trong 32 task của `maint` chiếm giữ cả 2 slot trong `3–8 giây`, mọi task của **Q1 (Trigger 2s)** sẽ phải xếp hàng đợi slot trống $\Rightarrow$ **độ trễ Q1 vọt lên `6–12 giây`**, phá vỡ trực tiếp cam kết **$p_{95} < 5\text{s}$** dù CPU không chết.
- **Áp lực RAM Host (`15.73 GB` tổng, `5.04 GB` trống lúc đo Phase 1)**:
  - Nếu nâng `.wslconfig` lên `6 GB` (hoặc `6.5 GB`) mà **không tắt** các dịch vụ nền Windows (`MSSQLSERVER`, `MSSQL$SQLEXPRESS`, `postgresql-x64-17`, `MongoDB`, `Redis` đang chiếm `~330 MB` trực tiếp + cache) và trình duyệt/IDE nặng, Windows sẽ đẩy mạnh `pagefile.sys` (`7.11 GB`), làm tăng độ trễ I/O của cả `.vhdx` lẫn Shared Volume.

---

### 2.3. Tính khả thi của State Machine & Serving PostgreSQL 16

#### A. Hiệu năng Serialization & Ngân sách Độ trễ $p_{95} < 5\text{s}$ cho `applyInPandasWithState`
Ở tải danh định **50 msg/s** và chu kỳ **Trigger 2 giây**:
- Mỗi vi lô Q1 xử lý trung bình **`100` bản tin** (trải đều qua `4` partition $\Rightarrow$ ~`25` bản tin/partition, tối đa ~`25` trạm kích hoạt mỗi partition trong 1 vi lô).
- Kích thước trạng thái 1 trạm: mảng vòng 72 `float32/int32` (`288 bytes`) + ~12 trường scalar (`last_event_time`, bộ đếm `k_on`/`k_off`, cờ khóa, bộ đếm mưa/ngọt liên tục, `last_forecast_date`, `last_cmd`) $\approx$ **`500–800 bytes/trạm`**. Tổng 500 trạm $\approx$ **`0.4–0.5 MB`** — cực nhỏ, hầu như không tốn bộ nhớ State Store.
- **Ngân sách độ trễ đầu-cuối Q1 ở steady-state (từ Kafka `LogAppendTime` đến commit PostgreSQL)**:
  - Thời gian chờ Trigger `2s` (trung bình ~`1.0s`, $p_{95}$ ~ **`1.9s`**).
  - Đọc Kafka + `validate()` Catalyst + Shuffle 4 partitions: **`0.3–0.6s`**.
  - Arrow IPC Serialize + Python Worker `applyInPandasWithState` (100 dòng) + Deserialize: **`0.15–0.40s`** *(nếu `spark.python.worker.reuse=true` và state schema phẳng, không dùng `df.apply()` từng dòng chậm)*.
  - `foreachBatch` thu thập ~100 dòng + `psycopg2.extras.execute_values` (1 transaction) + Commit PostgreSQL: **`0.10–0.30s`**.
  - Ghi Spark Checkpoint (100 state deltas + offset log ra Shared Volume): **`0.20–0.50s`**.
  - **Tổng $p_{95}$ kỳ vọng**: **`2.65–3.70s`**, vừa đủ dưới ngưỡng **`5.0s`**. Tuy nhiên biên độ an toàn chỉ còn **`~1.3s`** — bất kỳ 1 đợt Full GC (`1–2s`), chậm I/O `.vhdx`, hay Head-of-Line Blocking từ Q2/Q3/`maint` đều sẽ đẩy $p_{95}$ vượt `5s`.

#### B. Rủi ro Logic & Độ tin cậy bên trong `applyInPandasWithState`
1. **Rủi ro mất `kafka_offset` hoặc sai thứ tự tie-break (`dt == 0`)**:
   - Đề xuất yêu cầu sắp xếp tất định theo `(raw_event_time, kafka_offset)` và giữ bản đến trước. Cần bảo đảm DataFrame đầu vào của `applyInPandasWithState` mang theo cột `offset` từ Kafka (`df.select(..., col("offset").alias("kafka_offset"))`) và kiểu `raw_event_time` giữ độ chính xác microsecond/millisecond trước khi sort trong Python.
2. **Rủi ro Watermark trên luồng stateful Q1**:
   - Nếu gắn `.withWatermark(...)` lên Q1 trước `applyInPandasWithState` để phục vụ late event, bản tin trễ `10–90s` vượt watermark sẽ bị Spark **âm thầm loại bỏ (drop)** trước khi vào hàm trạng thái hoặc gây tràn State Store nếu watermark đặt lớn.
   - **Thiết kế đúng**: Không đặt Watermark trên Q1; dùng `GroupStateTimeout.NoTimeout` (vì số trạm cố định 500, không tăng vô hạn theo thời gian) và tự kiểm tra `dt <= 0` (bỏ qua cập nhật trạng thái nhưng vẫn có thể log metric bản tin đến muộn) ngay trong Python.
3. **Bẫy mảng vòng 72 ô giờ khi mất tín hiệu dài (`> 72h`, PoC Test P4)**:
   - Theo đặc tả: khi `curr_hour > last_hour`, gán `0` từ `last_hour + 1` đến `min(curr_hour, last_hour + 72)` theo chỉ số `epoch_hour % 72`.
   - **Điểm cần soi kỹ trong code**: Phép dọn vòng lặp này **bắt buộc phải chạy TRƯỚC bước cộng thời lượng** và dùng `last_hour` / `curr_hour` theo giờ tuyệt đối (`int(epoch_sec // 3600)`), đồng thời bảo đảm `min(dt, 60s)` chỉ cộng vào ô `curr_hour % 72` (hoặc chia ranh giới giờ nếu cắt qua phút `00`), nếu không sau 4 ngày mất tín hiệu (`96 giờ`) mảng 72 ô rất dễ bị sót ô cũ hoặc cộng dồn sai giờ ranh giới.
4. **Rủi ro đọc file `forecasts/date=YYYY-MM-DD.json` trên Shared Volume (PoC Test P5)**:
   - **Race condition đọc nửa file**: Nếu tiến trình ML Batch ghi trực tiếp vào `forecasts/date=YYYY-MM-DD.json`, Python Worker trên Q1 có thể đọc đúng lúc file chưa flush xong $\Rightarrow$ `JSONDecodeError` $\Rightarrow$ rơi về `UNKNOWN`. Phải ghi ra file tạm `.tmp` trong cùng thư mục rồi `os.replace()` (atomic trên POSIX Shared Volume).
   - **Bẫy Negative Caching**: Nếu hàm worker cache kết quả `UNKNOWN` vào dict theo khóa ngày `YYYY-MM-DD` khi file chưa xuất hiện (ví dụ lúc `00:00:05 UTC+7` trước khi batch chạy xong), các vi lô kế tiếp trong suốt ngày đó sẽ bị kẹt mãi ở `UNKNOWN` dù file đã xuất hiện lúc `00:01:00`! **Không bao giờ cache trạng thái thiếu file (`UNKNOWN`)** (hoặc đặt TTL re-check `10–30s` khi chưa có file).

#### C. Tính lũy đẳng PostgreSQL 16, View `valve_command` & Bẫy Phân vùng
1. **Lũy đẳng `realtime_decisions` vs. Lỗi `CardinalityViolation` trên `station_current_status`**:
   - Với `realtime_decisions`: `INSERT ... ON CONFLICT (event_uuid, raw_event_time) DO NOTHING` (nhờ Partitioned Table của PostgreSQL yêu cầu partition key `raw_event_time` nằm trong PK/Unique constraint) đảm bảo an toàn tuyệt đối khi replay sau `SIGKILL` (PoC Test P3).
   - **Bẫy chết người ở `station_current_status`**: Trong một vi lô `2s` bình thường, mỗi trạm gửi `10s/lần` nên thường chỉ có 1 dòng/trạm. **Nhưng khi xả burst 60k–100k tin (PoC Test P2) hoặc có 1 trạm gửi trùng/liên tiếp trong 1 vi lô `2000` dòng**, 1 vi lô sẽ chứa **nhiều dòng cùng `station_id`**. Trong PostgreSQL, câu lệnh `INSERT INTO station_current_status ... VALUES (...) ON CONFLICT (station_id) DO UPDATE ...` sẽ **NÉM LỖI NGAY LẬP TỨC**: `ERROR: ON CONFLICT DO UPDATE command cannot affect row a second time` (`CardinalityViolation`), làm chết cả transaction `foreachBatch` và dừng Q1!
   - **Cách khắc phục bắt buộc**: Trong Python trước khi gọi `execute_values` cho `station_current_status`, phải gom nhóm/lọc trong bộ nhớ để giữ **duy nhất 1 dòng có `(raw_event_time, kafka_offset)` lớn nhất cho mỗi `station_id`**.
2. **View `valve_command` (`> 60s -> OFF`) & Tác động với bản tin hợp lệ đến trễ**:
   - Đề xuất dùng `now() - last_event_time > interval '60 seconds'` (`now()` trong PostgreSQL trả về thời điểm bắt đầu transaction `SELECT` của Grafana, là `TIMESTAMPTZ`). Cần thống nhất toàn bộ cột `last_event_time` và `raw_event_time` là `TIMESTAMPTZ` (lưu UTC) để tránh lệch múi giờ `UTC` vs `UTC+7`.
   - Lưu ý nghiệp vụ: Nếu một trạm gửi đúng bản tin mới nhất nhưng bị trễ mạng `65s` (nằm trong dải `10–90s` vẫn hợp lệ theo biên `[-24h, +5s]`), view `valve_command` sẽ trả về `OFF` cho đến khi có bản tin mới hơn (`<= 60s`). Điều này **nhất quán với nguyên tắc an toàn fail-safe** nhưng cần ghi chú rõ trong báo cáo để không hiểu nhầm là lỗi ở PoC Test P4.
3. **Rủi ro khóa bảng & Bẫy phân vùng `DEFAULT` trên PostgreSQL 16**:
   - **Khóa bảng `ACCESS EXCLUSIVE`**: Nếu luồng `maint` dùng `ALTER TABLE realtime_decisions DROP PARTITION ...` hoặc `DROP TABLE <old_partition>` trực tiếp trên bảng cha trong lúc Q1 đang `INSERT` mỗi 2 giây, thao tác `DROP`/`DETACH` thông thường sẽ xin khóa **`ACCESS EXCLUSIVE`** trên bảng cha `realtime_decisions`, làm **đóng băng mọi `INSERT` của Q1** (hoặc ngược lại bị `INSERT` chặn gây deadlock chờ khóa).
     - *Giải pháp*: Dùng `ALTER TABLE realtime_decisions DETACH PARTITION <p> CONCURRENTLY;` (hỗ trợ từ PG 14+) rồi mới `DROP TABLE <p>;`, và đặt `SET lock_timeout = '2000ms';` trong `maint`.
   - **Bẫy phân vùng `DEFAULT`**: Biên thời gian hợp lệ cho phép `raw_event_time >= ingestion_time - 24h`. Ví dụ ở ngày `D` lúc `00:30 UTC`, một bản tin trễ 2 giờ thuộc ngày `D-1` là hợp lệ; nếu `maint` đã lỡ `DROP` phân vùng `D-1` (do thiết kế PoC *"giữ 1 ngày khi test"* trong Bảng 2!), bản tin hợp lệ này sẽ **rơi vào phân vùng `DEFAULT`**. Một khi phân vùng `DEFAULT` đã chứa dù chỉ **1 dòng** có `raw_event_time` thuộc ngày `D+1` hoặc `D-1`, PostgreSQL sẽ **TỪ CHỐI lệnh `CREATE TABLE ... PARTITION OF realtime_decisions FOR VALUES FROM ...`** nếu vùng giá trị mới trùng dữ liệu đang nằm trong `DEFAULT`!
     - *Giải pháp*: Khi test phải giữ tối thiểu **3 ngày phân vùng** (`D-1`, `D`, `D+1`..`D+3`), chỉ xóa phân vùng `<= D-3`, và chỉ tạo `DEFAULT` kèm cảnh báo kiểm tra rỗng trước khi `ATTACH/CREATE`.

---

### 2.4. Rủi ro Lưu trữ (`< 5.5 GB` dữ liệu) & Đối chiếu Ổ đĩa Host

#### A. Bức tranh ổ đĩa Host từ Phase 1
- **Hiện trạng đo trực tiếp ở Phase 1**: Ổ duy nhất `C:` (`455.9 GB`) chỉ còn **`6.75 GB` trống (`98.5%` đã dùng)**. Hai tệp `.vhdx` chưa bật sparse chiếm `45.73 GiB` (Ubuntu `ext4.vhdx` = `28.89 GiB`, `docker_data.vhdx` = `16.72 GiB`), `C:\hiberfil.sys` = `6.29 GB`, `~/.m2` = `2.2 GB`.
- **Kết luận trực tiếp**: Nếu không giải phóng ổ `C:` về mức tối thiểu `35–50 GB` trống trước khi dựng Docker, **chắc chắn 100% sẽ chạm trần ổ đĩa (`ENOSPC`)** ngay ở bước pull image + giải nén layer Docker + ghi `.vhdx`.

#### B. Tốc độ tăng trưởng dữ liệu thực tế ở 50 msg/s & Các bẫy vượt trần `5.5 GB`
Giả sử mỗi bản tin JSON telemetry kích thước trung bình `~300 bytes` (7 trường + metadata):
- Ở tải danh định **50 msg/s**:
  - Lưu lượng thô: `50 × 300 B = 15 KB/s` = **`54 MB/giờ`** = **`1.296 GB/ngày`** (~`4.32 triệu` bản tin/ngày).
  - Ở tải phát triển `20 msg/s`: `~21.6 MB/giờ` = `~518 MB/ngày`.
- **4 nguồn phình đĩa dễ vượt mức `< 5.5 GB` của V4.0**:
  1. **Kích thước Docker Images thực tế lớn hơn Bảng 2 (~2.8 GB $\rightarrow$ thực tế `3.4–4.0 GB`)**:
     - `apache/spark:3.5.3-python3` (kèm OpenJDK 17 + Python + `/opt/jars` + `pandas`/`pyarrow`/`scikit-learn` cài thêm): **`~2.1–2.4 GB`** (cao hơn `1.8 GB` ước tính).
     - `apache/kafka:3.7.x`: **`~0.65–0.85 GB`** (bản JVM full thường nặng hơn `0.4 GB`).
     - `postgres:16-alpine`: **`~0.25 GB`**; `grafana/grafana-oss:11.x`: **`~0.42–0.50 GB`**.
     - $\Rightarrow$ Riêng Docker Images đã chiếm **`~3.4–4.0 GB`** (chưa tính build cache trung gian nếu tạo `Dockerfile` mà không `--no-cache` và dọn builder).
  2. **Bẫy `KAFKA_LOG_SEGMENT_BYTES` mặc định `1 GB`**:
     - V4.0 đặt `retention=2h, 128 MB/part` (`<= 512 MB`), nhưng mặc định của Kafka là **`log.segment.bytes=1073741824` (1 GB)** và `log.retention.check.interval.ms=300000` (5 phút). Kafka **không bao giờ xóa active segment**; nếu không cấu hình `KAFKA_LOG_SEGMENT_BYTES=33554432` (`32 MB`) và `KAFKA_LOG_SEGMENT_MS=1800000` (`30 phút`), mỗi trong 4 partition sẽ phình lên `1 GB` trước khi đủ điều kiện xóa!
  3. **Bẫy `VACUUM RETAIN 168 HOURS` (7 ngày) trên Delta Lake**:
     - Khi Q2 ghi Bronze mỗi `30s` (`120` tệp/giờ) và `maint` chạy `OPTIMIZE` gộp tệp nhưng `VACUUM` phải giữ lại lịch sử **7 ngày (`168 hours`)**, toàn bộ các tệp nhỏ trước compaction + dữ liệu trước xóa đều nằm lại trên Shared Volume trong suốt 7 ngày $\Rightarrow$ gây **khuếch đại dung lượng 2×–3×** (`~350–600 MB` nếu chạy vài giờ mỗi ngày, hoặc `~1.8–2.5 GB` nếu chạy liên tục 24h).
     - *Lưu ý*: Đây là giới hạn mặc định an toàn của Delta (`delta.deletedFileRetentionDuration`), **không nên hạ mù quáng về `0h` khi đang chạy Q3/maint song song** (vì có thể gây `FileNotFoundException` cho Q3 đang đọc snapshot cũ); trong chế độ PoC giữ `168h` nhưng khống chế thời lượng chạy benchmark 50 msg/s theo phiên `15–60 phút` và dọn sạch volume sau khi chốt tuần.
  4. **Spark Checkpoints & PostgreSQL 16**:
     - Q1 trigger `2s` tạo `1,800` commit/giờ (`offsets/` + `commits/` + `state/`). Với `minBatchesToRetain=10`, Spark giữ metadata ổn định ~`30–80 MB`, nhưng nếu chạy `applyInPandasWithState` với nhiều file state nhỏ trên filesystem ảo `.vhdx`, inode & block slack chiếm ~`100–200 MB`.
     - PostgreSQL 16: `realtime_decisions` có index PK `(event_uuid, raw_event_time)` + WAL (`max_wal_size=128MB`) tiêu tốn **`~250–300 bytes/dòng`** $\Rightarrow$ chạy 1 giờ ở 50 msg/s (`180k` dòng) tốn `~55 MB`, chạy **24 giờ liên tục sẽ tốn `~1.1–1.3 GB`** (vượt xa con số `< 0.2 GB` trong Bảng 2 vốn chỉ đúng cho phiên test 2–3 giờ!).
  5. **Docker `json-file` logs**: 8 container × `max-size: 10m` × `max-file: 2` = trần cứng **`160 MB`** (an toàn nếu áp dụng cho **100% service**, kể cả simulator).

---

## 3. Bảng Dự toán RAM & Disk Điều chỉnh Thực tế

### 3.1. Bảng Dự toán RAM Điều chỉnh Thực tế (So sánh với ~5.10 GB của V4.0)

| Thành phần | Dự toán V4.0 | Thực tế Steady-State (50 msg/s) | Thực tế Peak (Burst 100k + `maint`) | Trần `mem_limit` đề xuất | Ghi chú overhead ẩn đã tính bổ sung |
| --- | :---: | :---: | :---: | :---: | --- |
| **Apache Kafka (KRaft, 4 part)** | `~0.55 GB` | `0.50–0.60 GB` | `0.70 GB` | `768m` | `-Xmx300m` + page cache mmap log segment + JVM metaspace/off-heap. |
| **Spark Master** | `~0.30 GB` | `0.22–0.28 GB` | `0.30 GB` | `320m` | `-Xmx256m`, ít biến động. |
| **Spark Driver (JVM + Python)** | `~1.10 GB` | `1.05–1.20 GB` | `1.35 GB` | `1408m` | Bảng 2 bỏ sót **Driver Python process** (`150–280 MB` cho Py4J + `psycopg2` + `foreachBatch`) bên cạnh JVM `-Xmx768m` + `_delta_log` cache. |
| **Spark Worker 1** *(Daemon + Exec + Py)* | `~1.25 GB` | `1.10–1.25 GB` | `1.40 GB` | `1472m` *(hoặc 1 Worker 2.2 GB lúc dev)* | Gồm 3 tiến trình: Worker Daemon (phải ép `SPARK_DAEMON_MEMORY=128m`), Executor JVM `-Xmx512m` (`~780 MB` RSS tính cả off-heap), Python Worker (`~250–350 MB`). |
| **Spark Worker 2** *(Daemon + Exec + Py)* | `~1.25 GB` | `1.10–1.25 GB` | `1.40 GB` | `1472m` | Như Worker 1. Tổng 2 Workers ở peak lên tới `2.80 GB` (cao hơn `2.50 GB` của V4.0). |
| **PostgreSQL 16 (`alpine`)** | `~0.30 GB` | `0.22–0.28 GB` | `0.38 GB` | `448m` | `shared_buffers=96MB` + backend connections + `maintenance_work_mem` khi `DETACH`/index. |
| **Grafana + Python Simulator** | `~0.35 GB` | `0.32–0.40 GB` | `0.48 GB` | `256m` + `256m` | Grafana 11 (`~220–260 MB`), Simulator buffer 60k–100k tin burst (`~150–220 MB`). |
| **Tổng RAM Containers** | **`~5.10 GB`** | **`4.51–5.26 GB`** | **`6.01 GB`** | **Tổng cap `~6.4 GB`** | **Peak vượt trần `5.10 GB` ~`0.9 GB`**, chạm ngưỡng OOM trong WSL2 `6 GB`. |
| **WSL2 Overhead (`kernel + dockerd + page cache`)** | *(Chưa tính)* | `~0.55–0.75 GB` | `~0.80 GB` | — | Nếu giữ công cụ IDE/node/cgc trong cùng WSL2 (`1.2 GiB` như Phase 1), WSL2 `6 GB` (`5.8 GiB` usable) **CHẮC CHẮN OOM / Swap thrashing**. |
| **Tổng RAM cần trong `.wslconfig`** | `6 GB` | **`6.0–6.5 GB`** *(nếu WSL sạch)* | **`6.5–7.0 GB`** *(khuyến nghị khi test P1/P2/P6)* | — | Cần tắt dịch vụ DB Windows (`~330 MB`+) và không chạy IDE nặng song song khi đo benchmark. |

### 3.2. Bảng Dự toán Disk Điều chỉnh Thực tế (So sánh với < 5.5 GB của V4.0)

| Hạng mục | Dự toán V4.0 | Thực tế chế độ PoC/Demo *(đã tinh chỉnh, chạy phiên 2–4h)* | Thực tế chạy 24h liên tục *(nếu giữ mặc định)* | Trần đề xuất & Ghi chú kỹ thuật |
| --- | :---: | :---: | :---: | --- |
| **Docker Images (đã kéo)** | `~2.79 GB` | **`3.40–3.90 GB`** | `3.40–3.90 GB` | Spark 3.5+Python+libs (`~2.2 GB`) + Kafka (`~0.75 GB`) + Grafana (`~0.45 GB`) + PG16 (`~0.25 GB`). |
| **Kafka Data (`sensor_data` + `dlq`)** | `≤ 0.51 GB` | **`0.15–0.30 GB`** | `0.40–4.00 GB` *(nếu quên chỉnh segment)* | Bắt buộc đặt `KAFKA_LOG_SEGMENT_BYTES=33554432` (32 MB) và `retention.ms=7200000` (2h). |
| **Delta Lake (Bronze/Silver/Gold) + Checkpoint** | `< 0.80 GB` | **`0.35–0.65 GB`** | `1.80–2.80 GB` | `VACUUM RETAIN 168 HOURS` giữ dữ liệu 7 ngày $\Rightarrow$ chỉ giữ `< 0.8 GB` nếu tổng thời gian chạy 50 msg/s không quá 4–6 giờ/chu kỳ test. |
| **PostgreSQL 16 Data + WAL** | `< 0.20 GB` | **`0.15–0.25 GB`** | `1.10–1.40 GB` | ~`55 MB/giờ` ở 50 msg/s + `max_wal_size=128MB`; giữ 3 phân vùng ngày (`D-1..D+1`) cho an toàn biên `-24h`. |
| **ERA5-Land Parquet + Models** | `< 0.05 GB` | **`0.05–0.10 GB`** | `0.05–0.10 GB` | Đã xóa `.nc` gốc sau khi chuyển Parquet. |
| **Docker `json-file` Logs** | `~0.12 GB` | **`0.05–0.16 GB`** | `0.16 GB` | Trần cứng `10m × 2` file × 8 containers = `160 MB`. |
| **Build Cache & VHDX Slack** | *(Chưa tính)* | **`0.50–1.00 GB`** | `1.00–2.00 GB` | Layer build tạm + không tự thu hồi trong `.vhdx` nếu thiếu `sparseVhd=true`. |
| **Tổng cộng trên Đĩa** | **`~5.0–5.5 GB`** | **`4.65–6.36 GB`** *(chưa tính repo)* | **`7.91–14.36 GB`** | **So với hiện trạng `C:` chỉ còn `6.75 GB` trống**: **KHÔNG THỂ CHẠY** trước khi dọn ổ `C:` về tối thiểu `≥ 35–50 GB` trống. |

---

## 4. Top 5 Rủi ro Kỹ thuật Dễ Gây Trượt PoC Nhất & Giải pháp Giảm thiểu

### Rủi ro #1 (`P0 — CRITICAL`): Tràn Đĩa `ENOSPC` / Hỏng `.vhdx` và Vỡ Trần Lưu trữ `5.5 GB`
- **Cơ chế gây trượt PoC**: Ổ `C:` hiện chỉ còn **`6.75 GB` trống (`98.5%` đầy)**, trong khi `docker_data.vhdx` cũ đang chiếm `16.72 GiB` và Ubuntu `ext4.vhdx` chiếm `28.89 GiB` (đều tắt sparse). Ngoài ra, Kafka mặc định dùng `log.segment.bytes=1GB` sẽ giữ tới `4 GB` cho 4 partitions trước khi có thể xóa theo `retention=2h`.
- **Liên quan PoC Test**: Chặn ngay từ bước dựng cụm và **P1 (RAM, Đĩa & OOM)**.
- **Giải pháp & Cấu hình đề xuất**:
  1. Thực thi đầy đủ bước dọn đĩa ở Phase 1 (`powercfg /h off` giải phóng `6.29 GB`, `docker system prune -a --volumes` + `diskpart compact vdisk`, bật `sparseVhd=true`, dọn `~/.m2` `2.2 GB` và `~/.cache` `1.3 GB`) để ổ `C:` trống tối thiểu **`35–50 GB`**.
  2. Khóa chặt kích thước segment Kafka và giới hạn log trên **tất cả** service trong `docker-compose.yml`:
  ```yaml
  # Áp dụng cho dịch vụ kafka (KRaft)
  KAFKA_LOG_RETENTION_HOURS: 2
  KAFKA_LOG_RETENTION_BYTES: 134217728      # 128 MB / partition
  KAFKA_LOG_SEGMENT_BYTES: 33554432         # 32 MB / segment (bắt buộc thay cho 1 GB mặc định)
  KAFKA_LOG_SEGMENT_MS: 1800000             # 30 phút roll segment
  KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: 60000

  # Áp dụng logging anchor cho MỌI service trong docker-compose.yml
  x-logging: &default-logging
    driver: "json-file"
    options:
      max-size: "10m"
      max-file: "2"
  ```

---

### Rủi ro #2 (`P0 — CRITICAL`): OOMKilled Cụm Spark & Vỡ Trần `.wslconfig` `6 GB` khi Xả Burst + `maint`
- **Cơ chế gây trượt PoC**:
  1. Bảng 2 quên giới hạn `SPARK_DAEMON_MEMORY` (mặc định `1g`), quên RAM tiến trình Python trên Driver (`~250 MB`), và gộp tổng containers `~5.10 GB` vào WSL2 `6 GB` (`~5.8 GiB` usable) trong khi Ubuntu WSL2 nền đang ăn `1.2 GiB`.
  2. Trên cùng Executor JVM `-Xmx512m`, đồng thời chạy `HDFSBackedStateStoreProvider` (Q1 + Q3 `dropDuplicatesWithinWatermark` khi xả burst 100k tin), Q2 `.persist()`, Q3 `16m` Parquet và `maint` `OPTIMIZE` gây tràn Java Heap hoặc vượt `mem_limit: 1.25 GB`.
- **Liên quan PoC Test**: **P1 (OOM)**, **P2 (Xả backlog 60k–100k tin)**, **P6 (Bảo trì song song)**.
- **Giải pháp & Cấu hình đề xuất**:
  1. Nâng `.wslconfig` lên `memory=6656MB` (~`6.5 GB`, `swap=1GB`, `sparseVhd=true`, `processors=4`) và **dừng 5 dịch vụ DB Windows** (`Stop-Service postgresql-x64-17, MSSQLSERVER, 'MSSQL$SQLEXPRESS', MongoDB, Redis`) + đóng các agent/IDE nặng trong WSL2 khi chạy benchmark.
  2. Ép `SPARK_DAEMON_MEMORY=128m` trên các Spark Workers; giảm bớt áp lực Q3 (`maxBytesPerTrigger=8m` thay vì `16m`); chuyển sang **`RocksDBStateStoreProvider`** cho State Store (đẩy state của Q3 ra off-heap/disk thay vì ăn Heap JVM `512m`) và giảm `driver-memory` xuống `640m` để chừa headroom cho Driver Python process.
  3. **Phương án dự phòng dev**: Dùng **1 Spark Worker (`2.2 GB`, 2 cores)** trong lúc phát triển thường ngày; chỉ bật **2 Workers (`1.4 GB` mỗi Worker, 1 core/Worker)** cho kịch bản test HA `docker stop spark-worker-2`.
  ```properties
  # Spark env & conf chống OOM cho Worker -Xmx512m
  SPARK_DAEMON_MEMORY=128m
  spark.driver.memory=640m
  spark.executor.memory=512m
  spark.executor.memoryOverhead=384m
  spark.memory.fraction=0.6
  spark.memory.storageFraction=0.25
  spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
  spark.sql.streaming.stateStore.rocksdb.compactOnCommit=true
  spark.python.worker.reuse=true
  spark.sql.execution.arrow.pyspark.enabled=true
  ```

---

### Rủi ro #3 (`P1 — HIGH`): Head-of-Line Blocking trên 2 Slot CPU Làm Trượt $p_{95} < 5\text{s}$
- **Cơ chế gây trượt PoC**: Cụm Spark chỉ có **2 slot thực thi (`spark.cores.max=2`)**. Bộ lập lịch `FAIR` của Spark **không ngắt ngang** task đang chạy. Khi Q2 (`.coalesce(1)` ghi 10,000 bản ghi), Q3 (`16m` Parquet + watermark dedup), hoặc `maint` (`32` shuffle tasks) đồng thời chiếm cả 2 slot quá `2.5s`, các vi lô `2s` của Q1 bị kẹt ở hàng đợi $\Rightarrow$ độ trễ $p_{95}$ nhảy vọt lên `6–12 giây` dù steady-state không tải nền đạt `~3.2s`.
- **Liên quan PoC Test**: **P4 (Độ trễ $p_{95} < 5\text{s}$)** và **P6 (Bảo trì song song không nhảy $p_{95}$ Q1)**.
- **Giải pháp & Cấu hình đề xuất**:
  1. Khai báo tường minh `fairscheduler.xml` (với `weight=100` cho pool `fast`, `weight=2` cho `ingest_silver`, `weight=1` cho `maint`) và hạ `minShare=0` cho `ingest_silver`/`maint` để chúng không giữ slot tối thiểu.
  2. Giảm thời gian chiếm dụng mỗi task nền: giảm Q2 `maxOffsetsPerTrigger` từ `10000` xuống `5000` (hoặc giữ `10000` nhưng dùng `coalesce(2)` khi xả backlog), giảm Q3 `maxBytesPerTrigger` từ `16m` xuống **`8m`** để mỗi task nền kết thúc trong `< 1.0–1.5s`, nhường slot nhanh cho Q1.
  3. Đặt `Trigger(processingTime="1.5 seconds")` cho Q1 (giảm $p_{95}$ thời gian chờ trigger từ `1.9s` xuống `1.4s`, tạo thêm `0.5s` đệm cho ngân sách `5.0s`), và chạy `maint` theo lịch lệch pha (tránh kích hoạt đồng thời với thời điểm Q2/Q3 vừa trigger).
  ```xml
  <!-- configs/fairscheduler.xml -->
  <allocations>
    <pool name="fast">
      <schedulingMode>FAIR</schedulingMode>
      <weight>100</weight>
      <minShare>1</minShare>
    </pool>
    <pool name="ingest_silver">
      <schedulingMode>FAIR</schedulingMode>
      <weight>2</weight>
      <minShare>0</minShare>
    </pool>
    <pool name="maint">
      <schedulingMode>FIFO</schedulingMode>
      <weight>1</weight>
      <minShare>0</minShare>
    </pool>
  </allocations>
  ```

---

### Rủi ro #4 (`P1 — HIGH`): Đứt gãy Runtime Python `3.14.4` / Pandas `3.0` và Thiếu Transitive JARs `/opt/jars`
- **Cơ chế gây trượt PoC**: Chạy cục bộ trên `.venv` hiện hữu (`Python 3.14.4`, `pandas 3.0.5`, `pyarrow 25.0.1`) sẽ vỡ `cloudpickle` / Arrow serialization với PySpark `3.5`; biên dịch hoặc kéo nhầm `java-dl4j/pom.xml` sẽ đụng độ `SLF4J` + `Spark 3.5.0` vs `Delta 3.2.1` + off-heap `ND4J`; tải thiếu `delta-storage` hoặc `commons-pool2` vào `/opt/jars` sẽ gây `ClassNotFoundException` khi chạy offline không `--packages`.
- **Liên quan PoC Test**: Toàn bộ Tuần 1 (dựng cụm, P1, P2, P6).
- **Giải pháp & Cấu hình đề xuất**:
  1. Cô lập 100% Spark Driver/Workers trong `Dockerfile.spark` từ `apache/spark:3.5.3-python3` (Python `3.10/3.11`), ghim exact version thư viện Python và tải cứng **đủ 6 JAR** vào `/opt/jars`.
  2. Thiết lập biến môi trường `PYSPARK_PYTHON=/usr/bin/python3` và `PYSPARK_DRIVER_PYTHON=/usr/bin/python3` đồng nhất trong cả Driver và Workers; cấu hình `spark.jars` trỏ cứng tới `/opt/jars/*.jar` (không dùng `spark.jars.packages` lúc runtime).
  ```dockerfile
  # Phiên bản chuẩn đề xuất cho Dockerfile.spark
  FROM apache/spark:3.5.3-python3
  USER root
  RUN pip install --no-cache-dir \
      pyspark==3.5.3 \
      delta-spark==3.2.1 \
      pandas==2.2.3 \
      pyarrow==16.1.0 \
      numpy==1.26.4 \
      psycopg2-binary==2.9.9 \
      pyyaml==6.0.2 \
      jsonschema==4.23.0
  COPY opt/jars/*.jar /opt/jars/
  ENV PYSPARK_PYTHON=/usr/bin/python3 \
      PYSPARK_DRIVER_PYTHON=/usr/bin/python3
  ```

---

### Rủi ro #5 (`P1 — HIGH`): Lỗi `CardinalityViolation`, Khóa Phân vùng PostgreSQL 16 & Race Condition State Machine
- **Cơ chế gây trượt PoC**:
  1. **`CardinalityViolation` trên `station_current_status`**: Khi burst 100k tin hoặc có 2 bản tin cùng `station_id` rơi vào 1 vi lô `2s`, câu lệnh `INSERT ... ON CONFLICT (station_id) DO UPDATE` với `execute_values` nhiều dòng cùng `station_id` bị PostgreSQL từ chối và làm chết luồng Q1.
  2. **Khóa `ACCESS EXCLUSIVE` & Bẫy `DEFAULT` Partition**: Lệnh `DROP` phân vùng thông thường khóa bảng cha `realtime_decisions` chặn Q1; nếu test xóa phân vùng `D-1` quá sớm mà có bản tin trễ `-24h` rơi vào `DEFAULT`, các lệnh tạo phân vùng ngày kế tiếp sẽ lỗi. Cổng `5432` trên host đang bị `postgresql-x64-17` chiếm dụng.
  3. **State Machine**: Đọc nửa file `forecasts/date=YYYY-MM-DD.json` khi ML ghi file, hoặc cache vĩnh viễn trạng thái `UNKNOWN` trong ngày.
- **Liên quan PoC Test**: **P2 (Burst)**, **P3 (Replay & Lũy đẳng)**, **P4 (Trễ 10–90s & mất tín hiệu 4 ngày)**, **P5 (Đổi ngày UTC+7)**, **P6 (Bảo trì)**.
- **Giải pháp & Cấu hình đề xuất**:
  1. Đổi port publish trên Compose sang `5433:5432` (hoặc dừng `postgresql-x64-17` trên Windows).
  2. Trong `foreachBatch` của Q1, pre-dedup theo `station_id` (giữ bản có `(raw_event_time, kafka_offset)` lớn nhất) trước khi gọi `execute_values` vào `station_current_status`.
  3. Dùng `DETACH PARTITION ... CONCURRENTLY` + `lock_timeout` trong `maint`, giữ tối thiểu 3 ngày phân vùng (`D-1..D+1`), tạo trước 3–7 ngày phân vùng UTC, và ghi file dự báo bằng `os.replace()` + **không cache vĩnh viễn trạng thái `UNKNOWN`**:
  ```sql
  -- Chạy trong maint khi dọn phân vùng cũ (PostgreSQL 16)
  SET lock_timeout = '2000ms';
  ALTER TABLE realtime_decisions DETACH PARTITION realtime_decisions_y2026m12d10 CONCURRENTLY;
  DROP TABLE IF EXISTS realtime_decisions_y2026m12d10;

  -- View fail-safe chuẩn TIMESTAMPTZ (UTC)
  CREATE OR REPLACE VIEW valve_command AS
  SELECT
      station_id,
      CASE
          WHEN now() - last_event_time > INTERVAL '60 seconds' THEN 'OFF'
          ELSE virtual_valve_status
      END AS effective_command,
      virtual_valve_status AS raw_command,
      last_event_time,
      forecast_version,
      (now() - last_event_time > INTERVAL '60 seconds') AS is_failsafe_expired
  FROM station_current_status;
  ```

---

## 5. Cổng Chốt Trước Khi Bước Sang Phase 4 (Go / No-Go Checklist)

Trước khi bắt tay viết code hoặc dựng container ở Phase 4, cần xác nhận 5 điểm sau:

1. **[Hạ tầng Host — Bắt buộc]** Giải phóng ổ `C:` từ `6.75 GB` lên tối thiểu **`35–50 GB` trống** (tắt `hiberfil.sys`, prune `docker_data.vhdx`, bật `sparseVhd=true`, dọn `~/.m2` & `~/.cache`).
2. **[Cấu hình `.wslconfig` — Bắt buộc]** Chấp thuận nâng `.wslconfig` lên `memory=6656MB` (~`6.5 GB`) hoặc giữ `memory=6GB` nhưng **tắt hết công cụ/IDE nền trong WSL2 + tắt 5 dịch vụ DB Windows** trong lúc chạy benchmark.
3. **[Kiến trúc Khung — AD-01/02/03]** Chốt phương án **thuần Python (`PySpark` + `scikit-learn` + `PostgreSQL 16` + `Grafana`)** trên nhánh mới, đưa `java-dl4j/`, `train_single_lstm.py` và `stitch_smart_irrigation_decision_platform/` (tránh đụng cổng `3000`) ra ngoài lõi V4.0.
4. **[Tinh chỉnh Spark/Kafka/PG]** Áp dụng ngay 5 cấu hình giảm thiểu ở Mục 4 (`KAFKA_LOG_SEGMENT_BYTES=32MB`, `SPARK_DAEMON_MEMORY=128m`, `RocksDBStateStoreProvider`, `Q3 maxBytesPerTrigger=8m`, `Q1 Trigger 1.5s`, `DETACH CONCURRENTLY`, pre-dedup `station_current_status`).
5. **[Chiến lược Phiên Test PoC]** Chốt quy trình chạy tải `50 msg/s` theo từng phiên PoC (`15–60 phút/phiên`, dọn/reset volume khi sang tuần mới) để đảm bảo tổng đĩa dự án giữ an toàn dưới ngưỡng `< 5.5 GB` trong suốt 4 tuần.
