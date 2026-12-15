# CHƯƠNG 3. THIẾT KẾ VÀ XÂY DỰNG HỆ THỐNG

Chương này trình bày thiết kế kiến trúc, cơ chế đồng bộ và chuẩn hóa dữ liệu, đường ống xử lý dữ liệu lớn theo lô và theo luồng, phương pháp xây dựng các mô hình dự báo độ ẩm đất đa tầng kết hợp mô-đun khuyến nghị tưới theo chuẩn FAO-56, cũng như nền tảng giám sát trực quan cho bài toán hỗ trợ ra quyết định tưới tiêu thông minh tại vùng trồng lúa An Giang và Đồng Tháp thuộc Đồng bằng sông Cửu Long (ĐBSCL). Toàn bộ nội dung được biên soạn theo nguyên tắc đối chiếu trực tiếp từ cấu hình, công thức toán học và mã nguồn triển khai thực tế của hệ thống, đồng thời phân tách rạch ròi giữa kiến trúc phân tán mục tiêu và phạm vi vận hành của nguyên mẫu cục bộ hiện tại. Các phép đo định lượng, kết quả đánh giá sai số dự báo và kiểm định hiệu năng trên tập kiểm thử độc lập thuộc phạm vi của Chương 4 và không được đưa vào chương này.

---

## 3.1. Kiến trúc tổng thể và luồng dữ liệu hệ thống

### 3.1.1. Sơ đồ kiến trúc tổng thể giữa lớp xử lý theo lô và lớp xử lý tốc độ

Bài toán dự báo độ ẩm đất phục vụ điều phối tưới tiêu ở quy mô vùng đặt ra đồng thời hai yêu cầu kỹ thuật có tính chất đối nghịch: một mặt, mô hình học máy và học sâu cần khai thác chuỗi dữ liệu tái phân tích khí hậu–thổ nhưỡng dài hạn trong nhiều năm để nắm bắt quy luật mùa vụ và đặc trưng địa phương; mặt khác, hệ thống vận hành thực tế phải tiếp nhận liên tục dữ liệu quan trắc tần suất cao từ mạng lưới trạm cảm biến biên để cập nhật trạng thái ẩm độ và phát hành khuyến nghị tưới với độ trễ thấp. Xuất phát từ yêu cầu này, kiến trúc tổng thể của hệ thống được thiết kế theo mô hình lai gồm hai nhánh bổ trợ lẫn nhau là lớp xử lý theo lô và lớp xử lý tốc độ, minh họa tại Hình 3.1.

Miền không gian nghiên cứu bao phủ vùng tứ giác tọa độ tại An Giang và Đồng Tháp, được chia thành lưới đều kích thước $10 \times 12 = 120$ ô với độ phân giải $0{,}1^\circ \times 0{,}1^\circ$ trên hệ tọa độ địa lý chuẩn WGS84. Sau khi loại bỏ $4$ ô thuộc vùng biển không có giá trị thổ nhưỡng, hệ thống giữ lại $116$ ô đất liền hợp lệ để xây dựng mô hình và chọn lọc $42$ ô làm mạng lưới triển khai thí điểm, gồm $27$ ô thuộc địa bàn tỉnh An Giang và $15$ ô thuộc địa bàn tỉnh Đồng Tháp. Việc dùng chung một bộ lưới quy chiếu giữa dữ liệu lịch sử và mạng lưới trạm thí điểm cho phép đồng nhất hóa không gian dự báo mà không cần nội suy lại tọa độ khi suy luận trực tuyến.

Ở lớp xử lý theo lô, chuỗi dữ liệu tái phân tích khí hậu ERA5-Land trong $8$ năm ($2018\text{--}2025$, gồm $2.922$ ngày liên tục) được thu thập ở định dạng NetCDF, quy đổi về hệ đơn vị chuẩn SI, lọc bỏ các ô biển và chuyển sang định dạng lưu trữ cột Apache Parquet. Trên nền tảng dữ liệu bảng này, quy trình trích xuất đặc trưng tạo lập bộ $55$ biến đầu vào dạng bảng và bộ chuỗi $7$ ngày liên tiếp gồm $14$ biến khí tượng–đất–không gian, phục vụ huấn luyện ngoại tuyến các mô hình Random Forest, hồi quy tuyến tính có điều chuẩn Ridge bằng scikit-learn và các kiến trúc mạng bộ nhớ dài-ngắn LSTM bằng PyTorch. Các tập trọng số sau huấn luyện và chọn lọc trên tập kiểm định được xuất ra định dạng JSON cùng mã băm kiểm định toàn vẹn SHA-256 để bàn giao cho tầng suy luận thời gian thực.

Ở lớp xử lý tốc độ, hệ thống tổ chức luồng dữ liệu theo mô hình phân cấp thẩm quyền gồm năm tầng kế tiếp nhằm bảo đảm khả năng khôi phục trạng thái sau sự cố mà không làm sai lệch phiên bản dự báo. Tầng thứ nhất là kênh hàng đợi thông điệp thô trên Apache Kafka lưu giữ các bản tin quan trắc từ nút biên trong thời hạn $30$ ngày để hỗ trợ phát lại khi cần kiểm toán. Tầng thứ hai là vùng lưu trữ điểm kiểm tra nội bộ của Apache Spark Structured Streaming dùng riêng cho việc khôi phục vị trí đọc và dấu mốc thời gian trễ của truy vấn luồng. Tầng thứ ba là kênh đặc trưng ngày chuẩn tắc trên Apache Kafka, đóng vai trò nguồn thẩm quyền duy nhất kích hoạt suy luận mỗi khi một cửa sổ tổng hợp $24$ giờ hoàn tất. Tầng thứ tư là bộ nhớ đệm trạng thái đặt trên vùng nhớ máy ảo Java (JVM) với cấu trúc mảng vòng dung lượng $21$ ngày cho toàn bộ $116$ ô và yêu cầu tối thiểu $8$ ngày lịch sử liên tục để tái tạo đầy đủ các biến trễ và cửa sổ trượt. Tầng thứ năm được quy hoạch làm kho lưu trữ bền vững Apache Parquet phục vụ phân tích dài hạn.

```mermaid
flowchart TD
    subgraph BATCH["Lớp xử lý theo lô trên nền tảng Python"]
        B1["Thu thập ERA5-Land từ Copernicus CDS (2018–2025)"] --> B2["Chuẩn hóa NetCDF CF-1.7 (116 ô đất liền, 2.922 ngày)"]
        B2 --> B3["Chuyển đổi Apache Parquet (338.952 bản ghi)"]
        B3 --> B4["Trích xuất 55 đặc trưng và chuẩn hóa Z-score trên tập huấn luyện"]
        B4 --> B5["Huấn luyện Random Forest, Ridge và LSTM trên CPU"]
        B5 --> B6["Đóng gói trọng số JSON kèm mã băm SHA-256"]
    end

    subgraph SPEED["Lớp xử lý tốc độ trên cụm Kafka và Spark JVM"]
        S1["Nút cảm biến biên ESP32 Wokwi và mạng mô phỏng 42 trạm"] -->|"Giao thức MQTT hoặc bộ nhớ đệm"| S2["Tầng cầu nối nhập liệu chưa tách thành dịch vụ độc lập"]
        S2 -->|"Tầng 1: Kênh quan trắc thô"| S3["Apache Kafka 7.5.0 chế độ KRaft đơn nút"]
        S3 --> S4["Spark Structured Streaming 3.5.0 tổng hợp cửa sổ 24 giờ"]
        S4 -->|"Tầng 2: Điểm kiểm tra khôi phục Spark"| S4
        S4 -->|"Tầng 3: Đặc trưng ngày chuẩn tắc (hiện xuất ra console)"| S5["Bộ suy luận vi lô kết hợp Tầng 4: Bộ đệm trạng thái 21 ngày"]
        B6 -.->|"Nạp mô hình và kiểm định SHA-256"| S5
        S5 -->|"Bản tin dự báo 3x3 và khuyến nghị tưới"| S6["Kênh đầu ra dự báo và cảnh báo mục tiêu"]
        S4 -.->|"Tầng 5: Kho lưu trữ Parquet quy hoạch trong hợp đồng"| S7["Kho dữ liệu phân tích dài hạn"]
    end

    subgraph WEB["Nền tảng giám sát và quyết định trực quan trên Node.js"]
        W1["Dịch vụ Open-Meteo kết hợp mô hình cân bằng nước FAO-56 nội bộ"] --> W2["Máy chủ Express cổng 3000 và bộ quản lý trạng thái"]
        W2 <--> W3["Cơ sở dữ liệu SQLite chế độ WAL"]
        W2 -->|"Giao thức đẩy một chiều SSE"| W4["Bản đồ GIS Leaflet, điều khiển SCADA và Sentinel Assistant"]
    end
```

*Hình 3.1. Sơ đồ kiến trúc tổng thể gồm lớp xử lý theo lô, lớp xử lý tốc độ và nền tảng web trực quan, phân tách phạm vi triển khai thực tế của nguyên mẫu.*

Để bảo đảm tính trung thực khoa học của thiết kế, cần xác định rõ bốn giới hạn triển khai hiện hữu giữa kiến trúc phân tán mục tiêu và nguyên mẫu cục bộ trong mã nguồn. Thứ nhất, cấu hình Docker phục vụ hạ tầng thông điệp chỉ khởi tạo một nút Apache Kafka đơn lẻ chạy chế độ KRaft với giới hạn bộ nhớ $1.024\ \text{MB}$ và hệ số sao chép bằng $1$, chưa triển khai cụm Apache Spark phân tán hay hệ quản trị PostgreSQL độc lập. Thứ hai, toàn bộ mã nguồn xử lý luồng và suy luận viết bằng Java trên nền mô-đun Maven, trong khi gói xử lý luồng bằng Python hiện chưa có thành phần thực thi. Thứ ba, tầng kho lưu trữ Parquet bền vững ở lớp tốc độ mới dừng ở mức đặc tả hợp đồng và chưa có bộ ghi tự động từ Spark. Thứ tư, trong kịch bản khởi chạy toàn hệ thống, nền tảng web Node.js vận hành độc lập bằng mô-đun cân bằng nước vật lý nội bộ kết hợp dữ liệu thời tiết Open-Meteo và cơ sở dữ liệu nhúng SQLite, chưa tiêu thụ trực tiếp luồng thông điệp từ cụm Kafka và Spark.

| Thành phần kiến trúc | Công nghệ và phiên bản xác minh | Vai trò kỹ thuật chính | Ngưỡng chất lượng dịch vụ thiết kế |
| :--- | :--- | :--- | :--- |
| Lớp xử lý theo lô và mô phỏng biên | Python `3.14.4`, `xarray 2026.7.0`, `pandas 3.0.5`, `pyarrow 25.0.1`, `scikit-learn 1.9.1`, `torch 2.14.0+cpu` | Thu thập ERA5-Land, tạo $55$ đặc trưng, huấn luyện mô hình, mô phỏng nút biên | Tải danh định $0{,}14\text{--}0{,}70$ bản tin/giây; tải thử nghiệm ứng suất $\ge 500$ bản tin/giây |
| Hạ tầng hàng đợi phân tán | Confluent Kafka `7.5.0` chế độ KRaft | Lưu chuyển sự kiện quan trắc, đặc trưng ngày, dự báo, cảnh báo và bản tin lỗi | Độ trễ truyền tải tới tầng nhập liệu luồng dưới $500\ \text{ms}$ |
| Xử lý luồng và suy luận JVM | OpenJDK `17.0.21.1`, Apache Spark `3.5.0` (Scala `2.12`), Deeplearning4J và ND4J `1.0.0-M2.1`, Jackson `2.15.2` | Tổng hợp cửa sổ $24$ giờ, duy trì bộ đệm $21$ ngày, kiểm tra SHA-256 và định tuyến dự báo | Thời gian xử lý vi lô dưới $800\ \text{ms}$; suy luận $42$ ô dưới $700\ \text{ms}$; độ trễ p95 tổng hợp dưới $12{,}0\ \text{s}$; độ trễ p95 phát dự báo từng ô dưới $2{,}0\ \text{s}$; thời gian khôi phục dưới $60\ \text{s}$ |
| Thiết bị cảm biến biên ảo | PlatformIO nền tảng `espressif32`, Wokwi ESP32, `PubSubClient ^2.8`, `ArduinoJson ^7.0.4`, `DHT ^1.4.6` | Đọc nhiệt độ, độ ẩm không khí, bức xạ, lượng mưa, ẩm đất và phát MQTT | Chu kỳ phát bản tin quan trắc $2.000\ \text{ms}$; bản tin nhịp tim $5.000\ \text{ms}$ |
| Nền tảng web và lưu trữ cục bộ | Node.js `v22.16.0`, Express `^4.21.2`, SQLite chế độ WAL, Leaflet `1.9.4`, Chart.js `4.4.1` | Cung cấp dịch vụ REST, luồng đẩy SSE, bản đồ GIS, điều khiển SCADA mô phỏng và trợ lý AI | Giữ kết nối SSE bằng nhịp kiểm tra mỗi $15\ \text{s}$; tự động kết nối lại sau $5.000\ \text{ms}$ |

*Bảng 3.1. Tổng hợp ngăn xếp công nghệ, phiên bản thực tế xác minh từ mã nguồn và các chỉ tiêu thiết kế chất lượng dịch vụ.*

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận phạm vi mô tả kiến trúc trong báo cáo là nguyên mẫu tích hợp cục bộ đơn nút phục vụ kiểm chứng giải pháp kiến trúc phân tán mục tiêu.]`

---

### 3.1.2. Cơ chế đồng bộ và hợp đồng lược đồ dữ liệu

Trong một hệ thống đa ngôn ngữ kết hợp Python cho huấn luyện ngoại tuyến, Java trên Spark cho suy luận thời gian thực và Node.js cho giao diện trực quan, rủi ro sai lệch cấu trúc bản tin hoặc sai khác thứ tự đặc trưng có thể làm vô hiệu hóa kết quả dự báo mà không phát sinh lỗi cú pháp rõ ràng. Để kiểm soát rủi ro này, hệ thống áp dụng cơ chế quản trị bằng bộ hợp đồng lược đồ dữ liệu chuẩn JSON Schema Draft-07 và tập tin cấu hình YAML tách biệt hoàn toàn khỏi mã nguồn thực thi.

Về cơ chế đồng bộ thời gian, toàn bộ hệ thống quy chuẩn về múi giờ quốc tế UTC nhằm loại bỏ sự nhập nhằng do thay đổi múi giờ địa phương hoặc sai lệch đồng hồ phần cứng biên. Cửa sổ tổng hợp ngày được định nghĩa là cửa sổ lăn không chồng lấn dài $24$ giờ, tính từ `00:00:00 UTC` đến `23:59:59,999 UTC` mỗi ngày, tương ứng với khung giờ từ `07:00:00 ICT` ngày hôm nay đến `06:59:59,999 ICT` ngày hôm sau tại Việt Nam. Cơ chế đánh dấu thời gian trễ cho phép tiếp nhận dữ liệu đến muộn tối đa $4$ giờ kể từ mốc thời gian sự kiện lớn nhất đã ghi nhận trước khi đóng cửa sổ và xác nhận tính hoàn tất để kích hoạt suy luận. Các bản tin đến trễ vượt quá ngưỡng này bị loại khỏi luồng xử lý hiện hành và định tuyến sang kênh bản tin lỗi hoặc kênh hiệu chỉnh lịch sử với phạm vi lan truyền hiệu chỉnh tối đa $7$ ngày, tương ứng với độ dài phụ thuộc trễ lớn nhất của bộ đặc trưng.

Về cơ chế kiểm soát phiên bản và nhất quán trạng thái, hệ thống thiết lập bốn quy tắc bất biến đối với bộ nhớ đệm nóng trên JVM. Quy tắc thứ nhất khẳng định mọi bản ghi đặc trưng ngày chuẩn tắc bắt buộc phải xuất phát từ kênh đặc trưng ngày của tầng xử lý luồng. Quy tắc thứ hai nghiêm cấm bộ nhớ đệm tự cấp phát số phiên bản nhằm tránh xung đột trạng thái khi nhiều nút xử lý khởi động lại. Quy tắc thứ ba chỉ cho phép ghi đè dữ liệu ngày đã tồn tại khi số phiên bản mới lớn hơn hẳn số phiên bản hiện hành, áp dụng chiến lược thay thế có liên kết ngược tới mã sự kiện dự báo tiền nhiệm để duy trì lịch sử kiểm toán. Quy tắc thứ tư bác bỏ mọi bản tin có số phiên bản cũ hơn và yêu cầu các bản tin trùng số phiên bản phải có mã băm SHA-256 trên $10$ biến nguyên thủy hoàn toàn trùng khớp mới được coi là thao tác thử lại hợp lệ, qua đó bảo đảm tính bất biến khi phát sinh lặp thông điệp trên mạng.

Đối với dữ liệu đầu vào bị khuyết thiếu khi suy luận trực tuyến, hợp đồng đặc trưng quy định ba chính sách tách biệt theo bản chất vật lý: các biến tĩnh và biến lịch mùa vụ tuyệt đối không được phép khuyết; các biến khí tượng, bốc thoát hơi nước và độ ẩm đất cho phép điền tiếp từ giá trị liền trước với khoảng trống tối đa $1$ ngày; riêng lượng mưa chỉ được phép gán bằng $0$ khi có xác nhận tường minh không mưa từ cảm biến. Nếu vượt quá ngưỡng khoảng trống cho phép, bộ suy luận từ chối đưa ra dự báo cho ô lưới đó nhằm tránh lan truyền sai số giả tạo. Toàn bộ các lỗi phân tích cú pháp, vi phạm lược đồ, vượt biên vật lý, sai mã ô lưới, trễ quá ngưỡng hoặc thiếu trường bắt buộc đều được đóng gói thành bản tin lỗi kèm $7$ trường thông tin pháp y về phân vùng, độ lệch vị trí và tải thô ban đầu.

| Lược đồ dữ liệu chuẩn | Khóa định danh và phân vùng | Các nhóm trường dữ liệu bắt buộc chính | Vai trò trong luồng xử lý |
| :--- | :--- | :--- | :--- |
| Lược đồ quan trắc biên phiên bản 1 | Mã ô lưới chuỗi, mã sự kiện | Phiên bản lược đồ, mã phiên chạy, số thứ tự đơn điệu, mốc thời gian UTC, nhiệt độ, ẩm độ không khí, bức xạ, mưa, nguồn phát | Chuẩn hóa gói tin IoT đầu vào và khóa chặt thuộc tính mở rộng ngoài hợp đồng |
| Lược đồ nhịp tim thiết bị phiên bản 1 | Mã thiết bị, mã phiên chạy | Phiên bản lược đồ, mốc thời gian UTC, số thứ tự, thời gian hoạt động, tốc độ phát, độ sâu hàng đợi, tổng gói rớt, trạng thái nút | Giám sát sức khỏe nút biên theo bốn trạng thái khởi động, khỏe, suy giảm và đang dừng |
| Lược đồ bản ghi đặc trưng ngày phiên bản 1 | Mã ô lưới nguyên từ $0$ đến $115$, ngày tổng hợp | Phiên bản lược đồ, số phiên bản, cờ hoàn tất cửa sổ ngày, nhóm $10$ biến nguyên thủy khí tượng và đất | Nguồn sự kiện chuẩn tắc kích hoạt xây dựng đặc trưng và suy luận dự báo |
| Lược đồ dự báo độ ẩm đất phiên bản 1 | Khóa dự báo ô–ngày, mã sự kiện dự báo | Mã phiên bản đặc trưng, cờ phiên bản hiện hành, ma trận dự báo $3 \times 3$ cho $3$ tầng đất ở $3$ ngày tới, phiên bản mô hình | Phát hành kết quả dự báo kèm liên kết ghi đè phiên bản cũ |
| Lược đồ cảnh báo tưới phiên bản 1 | Mã sự kiện cảnh báo, mã ô lưới nguyên | Ngày dự báo, phiên bản đặc trưng, độ ẩm tầng rễ dự báo, cờ thiếu nước, định mức tưới ($0\text{--}45\ \text{mm}$), hành động | Truyền đạt trạng thái căng thẳng nước và khuyến nghị tưới tiêu |
| Lược đồ bản tin lỗi phiên bản 1 | Kênh nguồn, phân vùng, độ lệch | Mã lỗi chuẩn hóa trong $6$ loại lỗi, thông báo lỗi, mốc thời gian tiếp nhận, tải thô ban đầu | Lưu trữ pháp y phục vụ truy vết sự cố đường ống dữ liệu |

*Bảng 3.2. Đặc tả $6$ lược đồ hợp đồng dữ liệu chuẩn JSON Schema Draft-07 trong hệ thống.*

Quá trình kiểm toán sự thống nhất giữa tài liệu hợp đồng và mã nguồn thực thi đã phát hiện bốn điểm sai khác quan trọng cần minh bạch hóa. Điểm thứ nhất là sự không đồng nhất kiểu định danh ô lưới, trong đó lược đồ quan trắc biên dùng định dạng chuỗi ký tự nhưng các lược đồ đặc trưng ngày, dự báo và cảnh báo lại yêu cầu kiểu số nguyên từ $0$ đến $115$. Điểm thứ hai là sự thiếu hụt các trường nhiệt độ đất và độ ẩm đất ba tầng trong lược đồ quan trắc biên so với yêu cầu $10$ biến nguyên thủy của bản ghi đặc trưng ngày, bởi lược đồ quan trắc biên hiện khóa thuộc tính mở rộng và chỉ mang $4$ biến khí tượng. Điểm thứ ba là tài liệu nguồn gốc đặc trưng mô tả biến bốc thoát hơi nước tham chiếu theo phương pháp xấp xỉ Hargreaves-Samani, trong khi cấu hình chính và mô-đun tính toán thực tế lại cài đặt phương trình FAO-56 Penman-Monteith rút gọn. Điểm thứ tư là tập giá trị hợp lệ của trường hành động trong lược đồ cảnh báo tưới chỉ gồm hai nhãn kích hoạt tưới hoặc không hành động, nhưng mô-đun ước lượng khuyến nghị trên JVM lại xuất nhãn duy trì phơi khô theo kỹ thuật tưới ngập khô xen kẽ.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Cơ chế chuyển đổi kiểu mã ô lưới và phương án bổ sung các biến nhiệt độ đất, độ ẩm đất ba tầng từ bản tin quan trắc biên sang bản ghi đặc trưng ngày được giả định thực hiện qua tầng trung gian nào?]`

> **[Kiểm tra tuân thủ — Mục 3.1]**: Mục 3.1 đã phân tách rạch ròi giữa kiến trúc phân tán năm tầng mục tiêu và phạm vi triển khai nguyên mẫu cục bộ đơn nút; xác minh đầy đủ phiên bản công nghệ và chỉ tiêu thiết kế dịch vụ từ hệ thống cấu hình; công khai bốn điểm bất nhất giữa hợp đồng lược đồ và mã nguồn thực thi; tuân thủ tuyệt đối ranh giới chương khi không đưa số liệu kết quả thực nghiệm.

---

## 3.2. Xây dựng đường ống xử lý dữ liệu lớn theo lô và theo luồng

### 3.2.1. Thu thập dữ liệu ERA5-Land và chuyển đổi NetCDF sang Apache Parquet

Nguồn dữ liệu nền phục vụ huấn luyện và kiểm định mô hình thủy văn được khai thác từ bộ dữ liệu tái phân tích khí hậu–lục địa ERA5-Land thông qua dịch vụ Copernicus CDS `[CẦN TRÍCH DẪN: Muñoz-Sabater et al. 2021 - Tập dữ liệu tái phân tích ERA5-Land]`. Về lý thuyết, việc sử dụng dữ liệu tái phân tích cho phép khắc phục tình trạng thưa thớt và gián đoạn chuỗi quan trắc dài hạn của các trạm khí tượng mặt đất tại vùng nông nghiệp ĐBSCL, cung cấp chuỗi liên tục không gian–thời gian đồng nhất cho cả bề mặt khí quyển lẫn ba tầng đất đến độ sâu $100\ \text{cm}$. Về kỹ thuật thu thập, công cụ tải dữ liệu chia nhỏ yêu cầu thành $8$ tác vụ theo từng năm từ `2018` đến `2025` thay vì tải gộp một lần nhằm tránh quá thời gian chờ của máy chủ CDS và hỗ trợ cơ chế tự động khôi phục khi gián đoạn kết nối thông qua kiểm tra tính toàn vẹn tệp nén trước khi giải nén.

Dữ liệu thu về có hệ quy chiếu WGS84 trên lưới đều $0{,}1^\circ \times 0{,}1^\circ$ (tương đương cạnh khoảng $11{,}1\ \text{km}$, được nội suy lại từ lưới Gauss nguyên thủy khoảng $9\ \text{km}$ của trung tâm dự báo thời tiết châu Âu), bao phủ khung tọa độ từ $10{,}10^\circ\text{N}$ đến $11{,}00^\circ\text{N}$ và từ $104{,}70^\circ\text{E}$ đến $105{,}80^\circ\text{E}$. Thời điểm lấy mẫu cố định là `00:00 UTC` mỗi ngày (tương ứng `07:00 ICT`), tạo thành $2.922$ bước thời gian liên tiếp. Bộ tiền xử lý sử dụng thư viện `xarray` và `netCDF4` tiến hành ghép nối $8$ tập tin theo chiều tọa độ, kiểm định tự động sự liên tục tuyệt đối của trục thời gian với bước nhảy $1$ ngày và không có mốc trùng lặp, đồng thời kiểm tra tính bất biến của mặt nạ giá trị khuyết giữa toàn bộ $9$ biến theo thời gian. Kết quả kiểm định khẳng định có đúng $116$ ô đất liền hợp lệ ($96{,}67\%$ tổng số $120$ ô) và $4$ ô biển cố định mang giá trị khuyết, làm cơ sở tạo lớp mặt nạ đất liền nhị phân hai chiều và gắn siêu dữ liệu chuẩn CF-1.7.

Song song với kiểm định không gian–thời gian, bộ tiền xử lý thực hiện quy đổi toàn bộ $9$ biến vật lý từ đơn vị gốc của kho lưu trữ sang đơn vị hệ SI thông dụng trong thủy nông và tiến hành sàng lọc tính hợp lệ vật lý theo từng nhóm biến, như tổng hợp tại Bảng 3.3. Nhóm biến nhiệt độ và độ ẩm đất mang ngữ nghĩa tức thời tại thời điểm `00:00 UTC` của ngày $D$, trong khi tổng lượng mưa và bức xạ mặt trời xuống bề mặt mang ngữ nghĩa tích lũy $24$ giờ kết thúc tại `00:00 UTC` của ngày $D$ (tức khoảng thời gian từ `07:00 ICT` ngày $D-1$ đến `07:00 ICT` ngày $D$). Đáng chú ý, phép kiểm tra tương thích nhiệt động học xác nhận không tồn tại điểm dữ liệu nào có nhiệt độ điểm sương vượt quá nhiệt độ không khí ở độ cao $2\ \text{m}$, đồng thời các sự kiện mưa cực đoan trên $100\ \text{mm/ngày}$ được bảo lưu nguyên vẹn để mô hình học được phản ứng thủy văn trong mùa mưa bão.

| Tên biến khí tượng và thổ nhưỡng | Đơn vị gốc | Đơn vị sau quy đổi và công thức | Ngữ nghĩa thời gian tại `00:00 UTC` ngày $D$ | Quy tắc sàng lọc hợp lệ vật lý |
| :--- | :--- | :--- | :--- | :--- |
| Nhiệt độ không khí độ cao $2\ \text{m}$ ($T_{2\text{m}}$) | $\text{K}$ | $^\circ\text{C}$ ($T - 273{,}15$) | Trạng thái tức thời | Kiểm tra dải $[15,\, 42]^\circ\text{C}$; thỏa $T_{\text{dew}} \le T_{2\text{m}}$ |
| Nhiệt độ điểm sương độ cao $2\ \text{m}$ ($T_{\text{dew}}$) | $\text{K}$ | $^\circ\text{C}$ ($T - 273{,}15$) | Trạng thái tức thời | Kiểm tra dải $[10,\, 35]^\circ\text{C}$; $0$ điểm vượt $T_{2\text{m}}$ |
| Nhiệt độ đất tầng mặt $0\text{--}7\ \text{cm}$ ($T_{s1}$) | $\text{K}$ | $^\circ\text{C}$ ($T - 273{,}15$) | Trạng thái tức thời | Kiểm tra dải $[15,\, 42]^\circ\text{C}$ |
| Nhiệt độ đất tầng rễ $7\text{--}28\ \text{cm}$ ($T_{s2}$) | $\text{K}$ | $^\circ\text{C}$ ($T - 273{,}15$) | Trạng thái tức thời | Kiểm tra dải $[15,\, 42]^\circ\text{C}$ |
| Độ ẩm thể tích đất tầng mặt $0\text{--}7\ \text{cm}$ ($\theta_1$) | $\text{m}^3/\text{m}^3$ | $\text{m}^3/\text{m}^3$ (giữ nguyên) | Trạng thái tức thời | Kiểm tra dải $[0{,}0,\, 0{,}6]\ \text{m}^3/\text{m}^3$ |
| Độ ẩm thể tích đất tầng rễ $7\text{--}28\ \text{cm}$ ($\theta_2$) | $\text{m}^3/\text{m}^3$ | $\text{m}^3/\text{m}^3$ (giữ nguyên) | Trạng thái tức thời | Kiểm tra dải $[0{,}0,\, 0{,}6]\ \text{m}^3/\text{m}^3$ |
| Độ ẩm thể tích đất tầng sâu $28\text{--}100\ \text{cm}$ ($\theta_3$) | $\text{m}^3/\text{m}^3$ | $\text{m}^3/\text{m}^3$ (giữ nguyên) | Trạng thái tức thời | Kiểm tra dải $[0{,}0,\, 0{,}6]\ \text{m}^3/\text{m}^3$ |
| Tổng lượng mưa ($P$) | $\text{m}$ | $\text{mm}$ ($P \times 1.000$) | Tích lũy $24$ giờ trước `00:00 UTC` | Kiểm tra giá trị âm; bảo lưu sự kiện $> 100\ \text{mm}$ |
| Bức xạ mặt trời xuống bề mặt ($R_s$) | $\text{J/m}^2$ | $\text{MJ/m}^2$ ($R_s / 10^6$) | Tích lũy $24$ giờ trước `00:00 UTC` | Kiểm tra giá trị âm |

*Bảng 3.3. Danh mục $9$ biến khí tượng–thổ nhưỡng ERA5-Land, phép quy đổi đơn vị SI, ngữ nghĩa thời gian và tiêu chí sàng lọc vật lý.*

Sau khi chuẩn hóa NetCDF, mô-đun chuyển đổi đọc mảng dữ liệu đa chiều theo lớp mặt nạ đất liền, đánh số tuần tự $116$ ô từ $0$ đến $115$, trải phẳng thành bảng cấu trúc thời gian–không gian gồm $116 \times 2.922 = 338.952$ dòng và $13$ cột (mã ô, vĩ độ, kinh độ, ngày và $9$ biến vật lý), sắp xếp theo thứ tự tăng dần của mã ô và ngày, xác nhận không còn bất kỳ giá trị khuyết nào rồi lưu trữ xuống định dạng Apache Parquet (dung lượng xấp xỉ $11\ \text{MB}$) bằng thư viện `pandas` và `pyarrow`.

Quá trình kiểm toán ghi nhận bốn giả định và giới hạn tại khâu tiền xử lý này. Thứ nhất, độ phân giải không gian $0{,}1^\circ \times 0{,}1^\circ$ phản ánh bình quân diện tích ô lưới khí hậu rộng hơn $120\ \text{km}^2$, không đồng nghĩa toàn bộ diện tích trong ô là đất canh tác lúa khi chưa chồng lớp bản đồ sử dụng đất chi tiết. Thứ hai, tần suất một mẫu mỗi ngày tại `00:00 UTC` bỏ qua dao động nhiệt–ẩm theo chu kỳ ngày đêm. Thứ ba, do dung lượng tập hợp thô sau khi cắt vùng nghiên cứu tương đối nhỏ, khâu chuyển đổi NetCDF sang Parquet được thực thi cục bộ bằng Python trên một máy thay vì chạy trên cụm Spark phân tán. Thứ tư, tồn tại sự sai khác đường dẫn thư mục đích giữa bước xuất dữ liệu chuẩn hóa và bước đọc đầu vào tạo tập bảng trong cấu hình, dù bản sao dữ liệu hợp lệ hiện diện ở cả hai vị trí.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận thuật toán nén mặc định của định dạng Parquet và chủ trương sử dụng Python đơn máy cho khâu chuyển đổi NetCDF trước khi đưa vào đường ống học máy.]`

---

### 3.2.2. Trích xuất đặc trưng nông học, tạo biến trễ và phân chia tập dữ liệu theo thời gian

Từ tập dữ liệu bảng trung gian chuẩn hóa, đường ống trích xuất đặc trưng tiến hành suy diễn các đại lượng nông học, thuộc tính không gian tĩnh, tính tuần hoàn mùa vụ và cấu trúc tự tương quan thời gian nhằm cung cấp đầy đủ thông tin cho các mô hình dự báo. Trước hết, nhu cầu bốc thoát hơi nước tham chiếu của bề mặt cỏ chuẩn $ET_0$ ($\text{mm/ngày}$) được tính theo phương trình FAO-56 Penman-Monteith phiên bản rút gọn `[CẦN TRÍCH DẪN: Allen et al. 1998 - Hướng dẫn tính toán nhu cầu nước cây trồng FAO-56]`. Do dữ liệu ERA5-Land đầu vào không mang biến tốc độ gió $10\ \text{m}$ và bức xạ sóng dài ròng trực tiếp, thiết kế cố định tốc độ gió ở độ cao $2\ \text{m}$ là $u_2 = 1{,}8\ \text{m/s}$, hệ số phản xạ bề mặt cây trồng $\alpha = 0{,}23$, hằng số tâm lý ẩm vùng đồng bằng thấp là $\gamma = 0{,}067\ \text{kPa}/^\circ\text{C}$, bỏ qua thông lượng nhiệt truyền vào đất ($G = 0$), đồng thời xấp xỉ bức xạ ròng $R_n = \max(0,\, 0{,}70 \cdot R_{ns})$ từ bức xạ sóng ngắn ròng $R_{ns} = (1 - \alpha)\,R_s$. Áp suất hơi bão hòa $e_s$, áp suất hơi thực tế $e_a$ theo công thức Tetens, độ dốc đường cong áp suất hơi bão hòa $\Delta$ và $ET_0$ được xác định như sau:

$$
e_s = 0{,}6108 \exp\!\left(\frac{17{,}27\, T_{2\text{m}}}{T_{2\text{m}} + 237{,}3}\right), \quad e_a = 0{,}6108 \exp\!\left(\frac{17{,}27\, T_{\text{dew}}}{T_{\text{dew}} + 237{,}3}\right), \quad \Delta = \frac{4098\, e_s}{(T_{2\text{m}} + 237{,}3)^2}
$$

$$
ET_0 = \max\!\left(0,\ \frac{0{,}408\,\Delta\, R_n + \gamma\,\frac{900}{T_{2\text{m}} + 273{,}15}\, u_2\, (e_s - e_a)}{\Delta + \gamma(1 + 0{,}34\, u_2)}\right)
$$

Tiếp theo, để mô hình nhận diện đặc thù thủy văn khu vực phụ thuộc vào vị trí địa lý so với hai nhánh sông chính của sông Mê Kông, hệ thống tính khoảng cách cung tròn Haversine ($R_{\text{Trái Đất}} = 6.371{,}0\ \text{km}$) từ tâm $(\phi_1, \lambda_1)$ của từng ô lưới đến hai tọa độ đại diện cố định của trục sông Tiền $(10{,}55^\circ\text{N},\ 105{,}40^\circ\text{E})$ và trục sông Hậu $(10{,}40^\circ\text{N},\ 105{,}15^\circ\text{E})$:

$$
d = 2 R_{\text{Trái Đất}} \arctan2\!\left(\sqrt{a},\ \sqrt{1 - a}\right), \quad a = \sin^2\!\left(\frac{\Delta\phi}{2}\right) + \cos\phi_1 \cos\phi_2 \sin^2\!\left(\frac{\Delta\lambda}{2}\right)
$$

Về biểu diễn chu kỳ thời gian, ngày trong năm ($\text{DOY} \in [1, 366]$) được ánh xạ qua cặp hàm điều hòa $\sin(2\pi \cdot \text{DOY}/365{,}25)$ và $\cos(2\pi \cdot \text{DOY}/365{,}25)$ kết hợp cùng chỉ số tháng nhằm bảo toàn tính liên tục qua ranh giới chuyển giao giữa ngày cuối năm và ngày đầu năm kế tiếp.

Nhằm nắm bắt tính tự tương quan thời gian và mối liên hệ thống kê giữa trạng thái khí tượng–thổ nhưỡng quá khứ với diễn biến độ ẩm đất trong những ngày tới, đường ống tạo các biến trễ với độ trễ $1$, $2$, $3$ và $7$ ngày theo từng ô lưới độc lập cho $7$ đại lượng gồm nhiệt độ không khí, lượng mưa, bức xạ mặt trời, $ET_0$ và độ ẩm đất ở cả ba tầng, sinh ra $28$ biến trễ. Cần nhấn mạnh rằng các biến trễ và thống kê cửa sổ trượt này phản ánh mối liên hệ thống kê theo chuỗi thời gian, không đồng nhất với quan hệ nhân quả vật lý thuần túy khi thiếu các thông số thủy lực học đất cục bộ. Đối với $10$ đặc trưng thống kê cửa sổ trượt trong $3$ ngày và $7$ ngày, phép tính dịch lùi một bước thời gian trước khi lấy trung bình hoặc tổng cộng dồn trên cửa sổ $[t-w, t-1]$ ($w \in \{3, 7\}$) cho lượng mưa, $ET_0$ và nhiệt độ không khí, qua đó loại trừ hoàn toàn thông tin của ngày hiện tại $t$ khỏi thống kê tích lũy quá khứ. Sau cùng, hai chỉ số cân bằng nước khí quyển tích lũy trong $3$ ngày và $7$ ngày được tính bằng hiệu giữa tổng lượng mưa và tổng $ET_0$ trên hai cửa sổ tương ứng. Cấu trúc đầy đủ gồm $55$ đặc trưng đầu vào và $9$ biến mục tiêu được tổng hợp tại Bảng 3.4.

| Nhóm đặc trưng | Số lượng | Thành phần đại lượng | Khả năng sử dụng theo kiến trúc mô hình |
| :--- | :--- | :--- | :--- |
| Thuộc tính không gian tĩnh | 2 | Khoảng cách tới sông Tiền ($d_{\text{Tiền}}$) và sông Hậu ($d_{\text{Hậu}}$); bổ sung vĩ độ, kinh độ cho bộ chuỗi | Dùng trực tiếp trong $55$ biến bảng; dùng $4$ biến không gian chuẩn hóa trong chuỗi $14$ biến của LSTM |
| Chu kỳ lịch mùa vụ | 3 | Cặp điều hòa ngày trong năm ($\sin$, $\cos$) và chỉ số tháng | Chỉ dùng trong mô hình dạng bảng và hồi quy tuyến tính; không đưa vào chuỗi LSTM |
| Đại lượng nguyên thủy tại ngày $t$ | 10 | $T_{2\text{m}}$, $T_{\text{dew}}$, $T_{s1}$, $T_{s2}$, $R_s$, $P$, $ET_0$, $\theta_1$, $\theta_2$, $\theta_3$ | Dùng chung cho cả mô hình bảng và mỗi bước thời gian của chuỗi LSTM $7$ ngày |
| Biến trễ thời gian ($1, 2, 3, 7$ ngày) | 28 | Giá trị dịch lùi $k \in \{1, 2, 3, 7\}$ ngày của $T_{2\text{m}}$, $P$, $R_s$, $ET_0$, $\theta_1$, $\theta_2$, $\theta_3$ | Dùng tường minh cho mô hình dạng bảng; được hàm ẩn trong $7$ bước chuỗi của LSTM |
| Thống kê cửa sổ trượt ($3, 7$ ngày) | 10 | Trung bình và tổng dịch lùi cho $P$, $ET_0$; trung bình dịch lùi cho $T_{2\text{m}}$ | Chỉ dùng trong mô hình dạng bảng |
| Cân bằng nước khí quyển | 2 | Hiệu tổng mưa trừ tổng $ET_0$ trên cửa sổ $3$ ngày và $7$ ngày | Chỉ dùng trong mô hình dạng bảng |
| Biến mục tiêu dự báo | 9 | Giá trị tương lai tại chân trời $T+1$, $T+2$, $T+3$ cho ba tầng đất $\theta_1$, $\theta_2$, $\theta_3$ | Là đầu ra dự báo trực tiếp hoặc sai phân phần dư so với ngày $t$ |

*Bảng 3.4. Cấu trúc phân nhóm của $55$ đặc trưng dạng bảng, $14$ đặc trưng chuỗi thời gian và $9$ biến mục tiêu.*

Sau khi loại bỏ $7$ ngày đầu (do biến trễ và cửa sổ $7$ ngày) cùng $3$ ngày cuối (do biến mục tiêu $T+3$) trên mỗi ô lưới, tập dữ liệu hoàn chỉnh gồm $337.792$ mẫu hợp lệ ($0$ giá trị khuyết). Khác với cách chia ngẫu nhiên dễ gây rò rỉ thông tin tương lai khi chuỗi thời gian có tính tự tương quan cao, hệ thống áp dụng chiến lược phân chia tuần tự tuyệt đối theo trục thời gian thành ba phân đoạn rời rạc, như trình bày tại Bảng 3.5. Toàn bộ tham số chuẩn hóa Z-score ($z = (x - \mu_{\text{train}})/\sigma_{\text{train}}$, ước lượng độ lệch chuẩn mẫu) được tính duy nhất trên tập huấn luyện ($2018\text{--}2022$) và áp dụng cố định lên tập kiểm định và tập kiểm thử.

| Phân đoạn dữ liệu | Khung thời gian hợp lệ thực tế | Số lượng mẫu ($116$ ô) | Tỷ lệ | Vai trò trong quy trình phát triển mô hình |
| :--- | :--- | :--- | :--- | :--- |
| Tập huấn luyện | `2018-01-08` đến `2022-12-31` | `211.004` | `62,47%` | Khớp trọng số mô hình và ước lượng trung bình, độ lệch chuẩn chuẩn hóa |
| Tập kiểm định | `2023-01-01` đến `2023-12-31` | `42.340` | `12,53%` | Chọn checkpoint mạng nơ-ron tốt nhất và đóng băng ánh xạ định tuyến lai |
| Tập kiểm thử | `2024-01-01` đến `2025-12-28` | `84.448` | `25,00%` | Đánh giá độc lập một lần duy nhất tại Chương 4 |

*Bảng 3.5. Thống kê phân chia tập dữ liệu theo chuỗi thời gian bảo toàn nhân quả.*

Về hạn chế của bước tạo đặc trưng, cần ghi nhận ba điểm sau. Thứ nhất, phép ước lượng $ET_0$ giả định tốc độ gió và hằng số tâm lý ẩm không đổi theo không gian–thời gian, đồng thời bỏ qua công thức tính bức xạ sóng dài ròng theo nhiệt độ tuyệt đối. Thứ hai, khoảng cách Haversine chỉ đo tới hai điểm trung tâm đại diện thay vì khoảng cách vuông góc tới toàn tuyến dòng chảy sông Tiền và sông Hậu. Thứ ba, kiểm toán phát hiện sự sai lệch giữa xử lý lô và xử lý luồng: mô-đun ngoại tuyến bằng Python tính thống kê cửa sổ trượt trên $[t-w, t-1]$ (loại trừ ngày $t$), trong khi bộ suy luận vi lô bằng Java lại cộng gộp cả ngày hiện tại $t$ vào tổng $3$ ngày và $7$ ngày. Sai khác này có thể tạo độ lệch phân phối đặc trưng khi đưa mô hình cây quyết định vào vận hành trực tuyến.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận giữ nguyên ghi nhận phát hiện lệch cửa sổ trượt giữa nhánh xử lý lô Python và nhánh suy luận trực tuyến Java để làm cơ sở hiệu chỉnh ở pha hoàn thiện.]`

---

### 3.2.3. Mô phỏng thiết bị biên ESP32 trên nền tảng Wokwi

Phân hệ thu thập dữ liệu biên đóng vai trò giả lập mạng cảm biến thực địa tại các ruộng lúa ĐBSCL, được xây dựng đồng thời theo hai hình thái bổ sung cho nhau: một nút phần cứng ảo ESP32 chạy trên trình giả lập Wokwi nhằm kiểm chứng khả năng đọc cảm biến, định thời gian và đóng gói bản tin MQTT; và một trình mô phỏng mạng lưới $42$ trạm bằng Python có tích hợp mô hình cân bằng nước vật lý để tạo lưu lượng dữ liệu kiểm thử áp lực tới $500$ bản tin mỗi giây.

Trên nút phần cứng ảo Wokwi, chương trình điều khiển được biên dịch bằng PlatformIO cho vi điều khiển dòng `esp32dev` trên khung Arduino, tích hợp các thư viện giao tiếp MQTT `PubSubClient ^2.8`, tuần tự hóa JSON `ArduinoJson ^7.0.4` và đọc cảm biến nhiệt–ẩm không khí `DHT ^1.4.6`. Sơ đồ đấu nối phần cứng ảo sử dụng một cảm biến DHT22 kết hợp ba biến trở tương tự qua bộ chuyển đổi tương tự–số $12\text{-bit}$ (giải giá trị từ $0$ đến $4.095$) và một đèn LED chỉ báo trạng thái truyền tin, chi tiết tại Bảng 3.6.

| Thiết bị ảo trong sơ đồ mạch | Chân kết nối trên ESP32 | Phép biến đổi vật lý từ tín hiệu đo | Xử lý mặc định và ngưỡng lọc nhiễu |
| :--- | :--- | :--- | :--- |
| Cảm biến nhiệt–ẩm không khí DHT22 | Chân số `GPIO 15` | Đọc trực tiếp nhiệt độ ($^\circ\text{C}$) và độ ẩm tương đối ($\%$) | Gán $29{,}5^\circ\text{C}$ và $78{,}0\%$ nếu đọc lỗi |
| Biến trở mô phỏng bức xạ mặt trời | Chân tương tự `GPIO 34` | $R_s = (\text{ADC} / 4.095{,}0) \times 35{,}0\ \text{MJ/m}^2$ | Làm tròn tới $0{,}1\ \text{MJ/m}^2$ |
| Biến trở mô phỏng lượng mưa | Chân tương tự `GPIO 35` | $P = (\text{ADC} / 4.095{,}0) \times 50{,}0\ \text{mm}$ | Cắt nhiễu thành $0{,}0\ \text{mm}$ khi $P < 0{,}5\ \text{mm}$ |
| Biến trở mô phỏng độ ẩm đất điện dung | Chân tương tự `GPIO 32` | $\theta_{\text{VWC}} = 0{,}15 + (\text{ADC} / 4.095{,}0) \times 0{,}35\ \text{m}^3/\text{m}^3$ | Đánh giá ngưỡng cục bộ dưới $0{,}24$ và $0{,}30\ \text{m}^3/\text{m}^3$ |
| Đèn LED báo trạng thái và điện trở $220\,\Omega$ | Chân số `GPIO 2` | Nhấp nháy báo hiệu kết nối và chu kỳ phát bản tin | Chỉ báo trực quan tại nút |

*Bảng 3.6. Cấu hình đấu nối chân phần cứng và hàm chuyển đổi giá trị cảm biến trên nút ESP32 Wokwi.*

Nút ESP32 ảo kết nối mạng WiFi giả lập của Wokwi, đồng bộ thời gian thực UTC qua giao thức đồng bộ thời gian mạng NTP từ hai máy chủ thời gian chuẩn với độ lệch múi giờ bằng $0$, sau đó thiết lập kết nối MQTT tới máy chủ trung gian công cộng hoặc máy chủ cục bộ (cỡ bộ đệm $1.024\ \text{byte}$). Chương trình duy trì hai chu kỳ độc lập: phát bản tin quan trắc định danh cố định cho trạm biên số $01$ và ô ruộng số $01$ mỗi $2.000\ \text{ms}$, đồng thời phát bản tin nhịp tim giám sát tình trạng hoạt động mỗi $5.000\ \text{ms}$.

Ở cấp độ mô phỏng mạng lưới $42$ trạm và kiểm thử tải cao bằng Python, trình điều phối nút biên triển khai kiến trúc đa luồng gồm ba luồng thực thi tách biệt: luồng sinh dữ liệu nối kết mô hình vật lý FAO-56 với thời tiết trực tuyến từ Open-Meteo, luồng điều phối truyền tải và luồng phát nhịp tim. Hai luồng đầu giao tiếp qua hàng đợi có giới hạn sức chứa $5.000$ bản tin với chính sách tràn loại bỏ phần tử cũ nhất nhằm bảo vệ bộ nhớ khỏi tràn cục bộ khi mất mạng, đồng thời ghi nhận tổng số bản tin bị loại bỏ vào bản tin nhịp tim. Đặc biệt, hệ thống tách biệt hai loại đồng hồ: đồng hồ thời gian thực UTC định chuẩn ISO-8601 chỉ phục vụ gắn nhãn thời gian sự kiện trong hợp đồng dữ liệu, trong khi đồng hồ đơn điệu của hệ điều hành dùng để điều tiết nhịp độ phát tin (mục tiêu $500$ bản tin/giây theo từng lô $25$ bản tin) và đo thời gian hoạt động, nhờ đó miễn nhiễm trước hiện tượng nhảy giờ khi đồng bộ NTP (giới hạn độ trôi tối đa cho phép $500{,}0\ \text{ms}$). Tầng trừu tượng hóa truyền tải hỗ trợ chuyển đổi linh hoạt giữa giao thức MQTT chất lượng dịch vụ mức $1$ (tự động kết nối lại theo hàm mũ từ $0{,}5\ \text{s}$ đến $15{,}0\ \text{s}$) và hàng đợi bộ nhớ nội bộ dung lượng $10.000$ bản tin phục vụ kiểm thử đơn vị ngoại tuyến.

Tuy nhiên, phân hệ thiết bị biên hiện tồn tại bốn giới hạn kỹ thuật rõ rệt. Thứ nhất, trên chương trình ESP32 Wokwi, giá trị độ ẩm đất đọc từ chân `GPIO 32` mới chỉ được in ra cổng nối tiếp để gắn nhãn cảnh báo cục bộ mà chưa được đóng gói vào bản tin JSON gửi qua MQTT do ràng buộc thuộc tính đóng của lược đồ quan trắc biên. Thứ hai, thư viện MQTT trên vi điều khiển chỉ hỗ trợ truyền một chiều ở mức chất lượng dịch vụ mức $0$ và chưa đăng ký lắng nghe kênh lệnh điều khiển phản hồi từ trung tâm. Thứ ba, các cảm biến bức xạ, mưa và ẩm đất được giả lập bằng biến trở tuyến tính chưa hiệu chuẩn phi tuyến theo đặc tính đất phù sa, kênh truyền MQTT không mã hóa TLS và không xác thực người dùng, đồng thời mã nguồn sử dụng cấu trúc cấp phát bộ đệm JSON kiểu cũ trong môi trường thư viện thế hệ mới. Thứ tư, công cụ kiểm chứng luồng Wokwi mới dừng ở mức lắng nghe MQTT và xác thực lược đồ ra màn hình điều khiển, chưa có tiến trình cầu nối đẩy trực tiếp bản tin từ MQTT sang cụm Apache Kafka.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận chương trình điều khiển ESP32 đã được biên dịch thực tế với phiên bản ArduinoJson ^7.0.4 và có tồn tại thành phần cầu nối từ MQTT sang Kafka bên ngoài phạm vi kho mã nguồn hay không?]`

---

### 3.2.4. Đường ống dữ liệu thời gian thực với Apache Kafka và Spark Structured Streaming

Đường ống xử lý dữ liệu thời gian thực được thiết kế trên nền tảng Apache Kafka `7.5.0` kết hợp với Apache Spark Structured Streaming `3.5.0` `[CẦN TRÍCH DẪN: Armbrust et al. 2018 - Mô hình xử lý luồng có cấu trúc trên Apache Spark; Tài liệu Apache Kafka]`. Việc lựa chọn Apache Kafka vận hành ở chế độ KRaft thay vì kiến trúc phụ thuộc ZooKeeper giúp đơn giản hóa cấu hình cụm cục bộ và giảm chi phí đồng bộ siêu dữ liệu. Trong thiết kế phân vùng tại Bảng 3.7, khóa phân vùng cố định là mã ô lưới nhằm bảo đảm toàn bộ bản tin của cùng một ô đất liền luôn đi vào cùng một phân vùng, duy trì thứ tự thời gian cục bộ khi Spark đọc và gom nhóm theo ô. Toàn bộ $6$ kênh lưu thông tin đều thiết lập thời gian lưu giữ $30$ ngày để phục vụ khả năng phát lại dữ liệu khi khôi phục trạng thái hoặc kiểm toán lại sai số dự báo.

| Kênh thông điệp trên Kafka | Số phân vùng | Hệ số sao chép | Khóa phân vùng | Chức năng thiết kế trong hệ thống |
| :--- | :--- | :--- | :--- | :--- |
| Kênh quan trắc biên thô | 3 | 1 | Mã ô lưới | Tầng $1$: Tiếp nhận chuỗi bản tin cảm biến tần suất cao |
| Kênh đặc trưng ngày chuẩn tắc | 3 | 1 | Mã ô lưới | Tầng $3$: Phát hành bản ghi ngày đã đóng cửa sổ hoàn tất |
| Kênh dự báo độ ẩm đất | 3 | 1 | Mã ô lưới | Phát hành ma trận dự báo $3 \times 3$ kèm thông tin ghi đè phiên bản |
| Kênh khuyến nghị tưới tiêu | 3 | 1 | Mã ô lưới | Phát hành cảnh báo thiếu ẩm và định mức tưới bù đề xuất |
| Kênh bản tin lỗi | 1 | 1 | Mã ô lưới | Lưu giữ pháp y bản tin hỏng cấu trúc, sai giá trị hoặc trễ quá hạn |
| Kênh hiệu chỉnh lịch sử | 1 | 1 | Mã ô lưới | Tiếp nhận các bản hiệu chỉnh dữ liệu quá khứ trong vòng $3\text{--}15$ ngày |

*Bảng 3.7. Thiết kế phân vùng và lưu giữ của $6$ kênh thông điệp trên cụm Apache Kafka KRaft.*

```mermaid
flowchart LR
    K1["Kênh quan trắc thô trên Kafka (3 phân vùng)"] -->|"Bộ đọc luồng Spark"| TA["Bộ tổng hợp cửa sổ 24 giờ trên Spark (ngưỡng trễ 2 giờ)"]
    TA -->|"Mục tiêu: Kênh đặc trưng ngày (hiện xuất console)"| K3["Bản ghi đặc trưng ngày chuẩn tắc"]
    TA -.->|"Mục tiêu: Lỗi lược đồ và quá hạn"| DLQ["Kênh bản tin lỗi trên Kafka (1 phân vùng)"]
    K3 -->|"Khi cửa sổ hoàn tất"| FS["Bộ đệm trạng thái 21 ngày trên JVM (tối thiểu 8 ngày)"]
    FS -->|"Kiểm tra bất biến phiên bản và SHA-256"| FB["Tái tạo vector 55 đặc trưng và chuẩn hóa"]
    FB --> PR["Bộ định tuyến mô hình suy luận lai"]
    PR -->|"Ma trận dự báo 3x3"| IR["Bộ ước lượng khuyến nghị tưới FAO-56"]
    PR --> OUT1["Bản tin dự báo phiên bản 1"]
    IR --> OUT2["Bản tin cảnh báo tưới phiên bản 1"]
```

*Hình 3.2. Sơ đồ luồng xử lý dữ liệu thời gian thực từ Apache Kafka qua Spark Structured Streaming tới bộ suy luận JVM.*

Về mặt logic xử lý, đường ống luồng giải quyết bài toán lệch pha tần suất lấy mẫu giữa dữ liệu quan trắc IoT tần suất cao (chu kỳ vài giây đến vài phút) và chu kỳ dự báo theo ngày của mô hình học máy. Bộ tổng hợp thời gian trong Spark Structured Streaming đọc dữ liệu từ kênh Kafka ở chế độ lấy từ mốc mới nhất, phân tích chuỗi JSON theo lược đồ gồm $7$ trường thông tin (mã thiết bị, mã ô nguyên, dấu thời gian, nhiệt độ không khí, ẩm độ không khí, nhiệt độ đất và độ ẩm đất), áp dụng ngưỡng đánh dấu dữ liệu đến trễ $2$ giờ và gom nhóm theo cửa sổ không chồng lấn $24$ giờ cho từng cặp ô lưới và thiết bị. Trên mỗi cửa sổ, truy vấn tính giá trị trung bình, nhỏ nhất, lớn nhất của nhiệt độ không khí cùng giá trị trung bình của ẩm độ không khí, nhiệt độ đất, độ ẩm đất và đếm số lượng mẫu hợp lệ, chạy theo chu kỳ kích hoạt vi lô $10$ giây kết hợp điểm kiểm tra khôi phục trạng thái.

Ở tầng suy luận vi lô tiếp theo, bộ xử lý nhận từng bản ghi đặc trưng ngày đã đóng cửa sổ để nạp vào bộ nhớ đệm trạng thái dạng bảng băm đồng bộ theo từng ô lưới. Mỗi ô lưu tối đa $21$ ngày lịch sử liên tiếp và chỉ kích hoạt quy trình dự báo khi đã tích lũy đủ ít nhất $8$ ngày (từ ngày $t-7$ đến ngày $t$) để tính đủ các biến trễ bậc $7$ và cửa sổ trượt $7$ ngày. Từ lát cắt $8$ ngày này, bộ xử lý tái tạo vector $55$ đặc trưng thô, băm chuỗi khóa định danh ô–ngày–phiên bản bằng thuật toán SHA-256 làm mã sự kiện dự báo duy nhất, gọi bộ định tuyến mô hình tạo ma trận $3 \times 3$, tính toán định mức tưới và xuất cặp bản tin dự báo và cảnh báo tưới chuẩn hóa.

Kiểm toán chi tiết mã nguồn cho thấy phân hệ Spark Structured Streaming và suy luận vi lô hiện dừng ở mức nguyên mẫu kiểm chứng tích hợp và tồn tại bốn hạn chế cần minh bạch hóa. Thứ nhất, bộ tổng hợp thời gian trong Spark cài đặt ngưỡng trễ $2$ giờ (mâu thuẫn với ngưỡng $4$ giờ trong hợp đồng đồng bộ thời gian) và sử dụng lược đồ đầu vào chỉ gồm một biến nhiệt độ đất và một biến độ ẩm đất, chưa khớp với lược đồ quan trắc biên $4$ biến khí tượng lẫn cấu trúc $3$ tầng đất. Thứ hai, truy vấn Spark hiện xuất dữ liệu tổng hợp ra màn hình điều khiển ở chế độ cập nhật thay vì ghi ra kênh đặc trưng ngày của Kafka hay phân tách nhánh lỗi sang kênh bản tin lỗi. Thứ ba, bộ xử lý vi lô mới được kiểm chứng thông qua bộ kiểm thử tích hợp JUnit chứ chưa gắn vào một chương trình điều khiển hoàn chỉnh kết nối trực tiếp vào vòng lặp đọc–ghi luồng Kafka trên cụm phân tán, đồng thời chưa có mã tự động khởi tạo các kênh Kafka khi triển khai. Thứ tư, tại bước gọi bộ định tuyến suy luận trong bộ xử lý vi lô, lời gọi hàm hiện truyền giá trị độ ẩm quán tính của ngày hiện tại vào hai vị trí kết quả của mô hình mạng nơ-ron và mô hình tuyến tính phần dư thay vì thực thi trực tiếp hai mô-đun suy luận tương ứng, dẫn tới vector đặc trưng đã chuẩn hóa chưa được dùng để dựng tensor chuỗi đầu vào cho mạng LSTM trong luồng kết nối này.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận trình bày luồng Kafka và Spark Structured Streaming ở mức thiết kế mục tiêu kết hợp kiểm chứng tích hợp JUnit như hiện trạng mã nguồn, hay có mã nguồn bổ sung hoàn thiện vòng nối Kafka đầu cuối?]`

> **[Kiểm tra tuân thủ — Mục 3.2]**: Mục 3.2 đã diễn giải đầy đủ cơ sở thủy văn và kỹ thuật của quy trình thu thập ERA5-Land, phép biến đổi sang SI, các phương trình FAO-56 Penman-Monteith rút gọn và Haversine, cấu trúc $55$ đặc trưng cùng phân chia dữ liệu bảo toàn nhân quả, phần cứng biên ESP32 Wokwi và đường ống Kafka–Spark; đồng thời làm rõ tính chất tương quan thống kê của biến trễ và công khai toàn bộ sai khác kỹ thuật phát hiện trong kiểm toán mà không đưa số liệu kết quả của Chương 4.

---

## 3.3. Xây dựng mô hình dự báo và lõi ra quyết định tưới tiêu

### 3.3.1. Thiết kế các mô hình dự báo độ ẩm đất gồm mô hình cơ sở, Random Forest và LSTM

Bài toán dự báo độ ẩm đất đa tầng và đa chân trời được xây dựng nhằm ước lượng đồng thời trạng thái độ ẩm thể tích $\theta_{d, t+h}$ tại ba độ sâu chuẩn của ERA5-Land gồm tầng mặt $0\text{--}7\ \text{cm}$ ($\theta_1$), tầng rễ hoạt động $7\text{--}28\ \text{cm}$ ($\theta_2$) và tầng sâu dự trữ $28\text{--}100\ \text{cm}$ ($\theta_3$) qua ba chân trời thời gian $h \in \{1, 2, 3\}$ ngày tới. Xét về mặt vật lý đất, độ ẩm thể tích tại tầng đất nông và sâu có tính quán tính rất cao trong chu kỳ ngắn hạn do dung tích trữ nước lớn và quán tính thấm mao dẫn chậm. Nếu huấn luyện mô hình dự báo trực tiếp giá trị tuyệt đối $\hat{y}_{d, t+h} = f(\mathbf{x}_t)$, mô hình học sâu có thể phải tiêu tốn phần lớn năng lực biểu diễn chỉ để xấp xỉ lại mức nền độ ẩm hiện tại thay vì tập trung vào biên độ biến thiên do mưa và bốc thoát hơi nước. Do đó, nghiên cứu thiết kế song song hai cơ chế học gồm dự báo trực tiếp và **học phần dư** quanh mốc quán tính $\theta_{d,t}$ của ngày hiện tại:

$$
\Delta y_{d, t+h} = \theta_{d, t+h} - \theta_{d, t}, \qquad \hat{y}_{d, t+h} = \theta_{d, t} + f_{\text{res}}(\mathbf{x}_t)_{d,h}
$$

Để bảo đảm tính công bằng khi đối chiếu các họ thuật toán, toàn bộ các mô hình ứng viên đều được huấn luyện và đánh giá trên cùng phân chia thời gian nghiêm ngặt (huấn luyện 2018–2022, kiểm định 2023 và kiểm thử 2024–2025), cùng tập biến nguyên thủy và cùng bộ thước đo sai số. Tuy nhiên, do đặc thù kiến trúc khác biệt giữa học máy trên dữ liệu bảng và mạng nơ-ron hồi quy trên chuỗi thời gian, biểu diễn đầu vào có sự phân hóa bắt buộc: mô hình hồi quy tuyến tính và Random Forest sử dụng trực tiếp vector $55$ đặc trưng dạng bảng ở giá trị thô (tích hợp sẵn biến trễ, thống kê cửa sổ trượt, lịch mùa vụ và cân bằng nước khí quyển) trên toàn bộ mẫu của mỗi tập; ngược lại, các biến thể mạng LSTM tiếp nhận tensor chuỗi trượt $7$ ngày liên tiếp của $10$ biến động hoặc $14$ biến ($10$ biến động kết hợp $4$ biến không gian tĩnh gồm vĩ độ, kinh độ, khoảng cách sông Tiền và sông Hậu) đã chuẩn hóa Z-score, không chứa các biến lịch mùa vụ hay cân bằng nước tích lũy tường minh. Ngoài ra, do cơ chế cắt cửa sổ $7$ ngày độc lập trong từng phân đoạn ở nhóm mô hình chuỗi, $6$ ngày đầu tiên của mỗi ô lưới ở tập kiểm định và tập kiểm thử không có mặt trong tập đánh giá chuỗi.

| Mô hình ứng viên | Chiến lược học | Biểu diễn dữ liệu đầu vào | Cấu hình kiến trúc và siêu tham số thực tế |
| :--- | :--- | :--- | :--- |
| Mô hình quán tính cơ sở | Không tham số | Giá trị $\theta_1, \theta_2, \theta_3$ tại ngày $t$ | Giữ nguyên giá trị ngày $t$ cho cả $T+1, T+2, T+3$; chuẩn đối sánh tối thiểu |
| Hồi quy tuyến tính phần dư Ridge | Học phần dư $\Delta y$ | Phiên bản thử nghiệm dùng $14$ biến chuẩn hóa tại ngày $t$; bản triển khai dùng $55$ đặc trưng thô | Hệ số điều chuẩn $L_2$ bằng $\alpha = 100{,}0$ cho từng mục tiêu |
| Random Forest trực tiếp | Dự báo trực tiếp $9$ mục tiêu | Vector $55$ đặc trưng dạng bảng ở giá trị thô | $60$ cây quyết định, độ sâu tối đa $15$, tối thiểu $8$ mẫu mỗi lá, tỷ lệ đặc trưng xét chia nhánh $0{,}6$, hạt giống ngẫu nhiên $42$ `[CẦN TRÍCH DẪN: Breiman 2001 - Phương pháp rừng ngẫu nhiên Random Forests]` |
| Random Forest phần dư | Học phần dư $9$ mục tiêu | Vector $55$ đặc trưng dạng bảng ở giá trị thô | Cùng siêu tham số với mô hình trực tiếp ($60$ cây, độ sâu $15$, tối thiểu $8$ mẫu mỗi lá, tỷ lệ đặc trưng $0{,}6$) |
| LSTM đơn luồng cơ sở | Dự báo trực tiếp $9$ mục tiêu | Tensor chuỗi $[B,\, 7,\, 10]$ chuẩn hóa Z-score | $2$ tầng LSTM ($64$ đơn vị ẩn mỗi tầng, tỷ lệ bỏ qua $0{,}1$) nối lớp kết nối đầy đủ $32$ nút hàm kích hoạt ReLU và đầu ra tuyến tính $9$ chiều; bộ tối ưu Adam (tốc độ học $0{,}003$, suy giảm trọng số $10^{-5}$), kích thước lô $512$, cắt ngưỡng gradient $1{,}0$, $12$ vòng lặp huấn luyện `[CẦN TRÍCH DẪN: Hochreiter & Schmidhuber 1997 - Mạng bộ nhớ dài-ngắn LSTM]` |
| LSTM trực tiếp mở rộng không gian | Dự báo trực tiếp $9$ mục tiêu | Tensor chuỗi $[B,\, 7,\, 14]$ chuẩn hóa Z-score | Cùng cấu trúc $2$ tầng LSTM ($64$ nút ẩn, tỷ lệ bỏ qua $0{,}1$) và đầu ra $9$ chiều; huấn luyện trên CPU trong $8$ vòng lặp với Adam (tốc độ học $0{,}003$) |
| LSTM phần dư đa nhánh chân trời | Học phần dư với $3$ nhánh chuyên biệt | Tensor chuỗi $[B,\, 7,\, 14]$ chuẩn hóa Z-score | Khung xương $2$ tầng LSTM ($64$ nút ẩn, tỷ lệ bỏ qua $0{,}1$) chia nhánh thành $3$ đầu dự báo độc lập cho $T+1$, $T+2$ và $T+3$, mỗi nhánh gồm lớp ẩn $32$ nút ReLU và đầu ra $3$ tầng đất; $8$ vòng lặp trên CPU |

*Bảng 3.8. Đặc tả thiết kế và siêu tham số thực tế của các mô hình dự báo độ ẩm đất trong hệ thống.*

Trong quá trình kiểm toán, phát hiện một sai lệch cấu hình giữa tệp thiết lập chung và mã nguồn huấn luyện thực tế: tệp cấu hình chung khai báo Random Forest gồm $100$ cây với độ sâu tối đa $12$, nhưng toàn bộ mã huấn luyện mô hình cây quyết định lẫn các tập trọng số cây đã đóng gói đều sử dụng $60$ cây với độ sâu tối đa $15$ nhằm cân bằng giữa sức chứa phi tuyến và kích thước tập tin suy luận.

Để tránh hiện tượng quá khớp vào dữ liệu kiểm thử khi lựa chọn kiến trúc cuối cùng, hệ thống thiết lập quy trình tuyển chọn mô hình hai giai đoạn. Ở giai đoạn thứ nhất, cả $6$ ứng viên độc lập (quán tính, tuyến tính phần dư, Random Forest trực tiếp, Random Forest phần dư, LSTM trực tiếp và LSTM phần dư đa nhánh chân trời) được đối sánh duy nhất trên tập kiểm định năm `2023` theo tiêu chí sai số RMSE nhỏ nhất cho từng cặp độ sâu–chân trời để đóng băng bảng ánh xạ định tuyến lai chuyên biệt. Ở giai đoạn thứ hai, ánh xạ đã đóng băng này mới được đánh giá một lần duy nhất trên tập kiểm thử `2024–2025` cùng bốn chiến lược kiến trúc tổng thể (một mô hình Random Forest đơn khối, chuyên biệt theo độ sâu bề mặt–tầng sâu, kiến trúc lai chọn lọc trên tập kiểm định, và một mô hình LSTM đơn khối), kết hợp khảo sát phương án hòa trộn lồi không âm bằng hồi quy Ridge ($\alpha = 10{,}0$) trên tập kiểm định.

Phương pháp đánh giá định lượng được thiết lập cho Chương 4 bao gồm bốn nhóm thước đo chuẩn thủy văn và thống kê không tham số: sai số toàn phương trung bình căn (RMSE), sai số tuyệt đối trung bình (MAE), hệ số hiệu quả Nash-Sutcliffe (NSE), hệ số kỹ năng so với quán tính (PSS) và chỉ số vi phạm cân bằng nước cột đất $E_{\text{wb}}$ ($\text{mm}$), kết hợp kiểm định thứ hạng dấu Wilcoxon, kích thước hiệu ứng Cohen's $d$ và khoảng tin cậy Bootstrap $95\%$ với $1.000$ lần lấy mẫu lặp lại trên $116$ ô lưới:

$$
\text{RMSE} = \sqrt{\frac{1}{N}\sum_{i=1}^{N}(y_i - \hat{y}_i)^2}, \quad \text{MAE} = \frac{1}{N}\sum_{i=1}^{N}|y_i - \hat{y}_i|, \quad \text{NSE} = 1 - \frac{\sum_{i=1}^{N}(y_i - \hat{y}_i)^2}{\sum_{i=1}^{N}(y_i - \bar{y})^2}, \quad \text{PSS} = \left(1 - \frac{\text{RMSE}_{\text{model}}}{\text{RMSE}_{\text{pers}}}\right) \times 100\%
$$

$$
E_{\text{wb}} = \frac{1}{N}\sum_{i=1}^{N}\left|\,1000\left(0{,}07\,\hat{\theta}_{1,i} + 0{,}21\,\hat{\theta}_{2,i} + 0{,}72\,\hat{\theta}_{3,i} - 0{,}07\,\theta_{1,0,i} - 0{,}21\,\theta_{2,0,i} - 0{,}72\,\theta_{3,0,i}\right) - (P_{h,i} - ET_{0,h,i})\,\right|
$$

trong đó $0{,}07\ \text{m}$, $0{,}21\ \text{m}$ và $0{,}72\ \text{m}$ là bề dày tương ứng của ba tầng đất theo cấu hình ERA5-Land. Giới hạn thiết kế của khối mô hình hóa là các mạng LSTM đều được huấn luyện trên CPU với số vòng lặp cố định ngắn ($8$ hoặc $12$ vòng lặp, chọn lại trạng thái có mất mát kiểm định nhỏ nhất thay vì dừng sớm động theo ngưỡng kiên nhẫn), sử dụng hàm mất mát MSE thuần túy không áp đặt thành phần phạt bảo toàn khối lượng nước trong quá trình tối ưu hóa, đồng thời mã nguồn trích xuất trực tiếp trọng số từ checkpoint PyTorch và đối tượng scikit-learn sang định dạng JSON hiện chưa được lưu kèm trong kho mã nguồn.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Bổ sung thông tin hoặc mã nguồn của công cụ chuyển đổi trọng số từ checkpoint PyTorch và scikit-learn sang các tập tin JSON trong kho mô hình.]`

---

### 3.3.2. Tích hợp và triển khai bộ suy luận học sâu với Deeplearning4J

Nhằm triển khai suy luận đồng nhất trên cụm Apache Spark viết bằng ngôn ngữ Java và chạy trên máy ảo JVM, hệ thống xây dựng mô-đun suy luận tích hợp thư viện Deeplearning4J phiên bản `1.0.0-M2.1` cùng nền tảng tính toán mảng ND4J và DataVec trên Java `17` `[CẦN TRÍCH DẪN: Tài liệu kỹ thuật Deeplearning4J]`. Khi phân tích sâu mã nguồn, vai trò của thư viện Deeplearning4J và bộ suy luận thực thi được tổ chức qua hai tầng riêng biệt cần phân định rõ ràng.

Tầng thứ nhất là lớp định nghĩa kiến trúc đồ thị tính toán mẫu bằng API chuẩn của Deeplearning4J, mô tả mạng LSTM chia sẻ trọng số kết hợp nhúng không gian với đầu vào chiều $63$ (gồm $55$ đặc trưng thời tiết–đất cộng $8$ chiều vector nhúng giả định cho $116$ ô), cấu trúc gồm hai tầng LSTM ($64$ và $32$ nút ẩn, hàm kích hoạt tanh, tỷ lệ bỏ qua $0{,}1$), một lớp kết nối đầy đủ $32$ nút ReLU và lớp đầu ra $9$ mục tiêu tối ưu hóa theo Adam với tốc độ học $0{,}002$ và hàm mất mát MSE. Tuy nhiên, kiểm toán cho thấy lớp cấu hình này sử dụng kiểu đầu vào truyền thẳng thay vì kiểu đầu vào chuỗi tuần hoàn, chưa khai báo tầng nhúng không gian tường minh và không được nạp trong sổ đăng ký mô hình khi vận hành.

Tầng thứ hai là hệ thống thực thi suy luận thực tế trên JVM được quản lý bởi sổ đăng ký mô hình, bộ nhớ đệm cục bộ trên từng nút thực thi Spark và bộ định tuyến dự báo, như minh họa tại Hình 3.3. Lý do kỹ thuật cho thiết kế này là để tái lập hoàn toàn độ chính xác số học dấu phẩy động $64\text{-bit}$ chuẩn IEEE 754 của mô hình LSTM đa nhánh chân trời đã huấn luyện bằng PyTorch mà không gặp sai khác khi chuyển đổi đồ thị hoặc lỗi phụ thuộc thư viện liên kết động C++ của ND4J trên các môi trường cụm khác nhau. Trọng số từ checkpoint PyTorch được tuần tự hóa sang JSON (dung lượng $1{,}31\ \text{MB}$) và được bộ suy luận LSTM thuần Java tính toán lan truyền xuôi qua $7$ bước thời gian của tensor $[7, 14]$ với $64$ nút ẩn theo đúng thứ tự bốn cổng đầu vào ($\mathbf{i}_t$), quên ($\mathbf{f}_t$), cập nhật ($\tilde{\mathbf{c}}_t$) và đầu ra ($\mathbf{o}_t$), sau đó đi qua nhánh dự báo chân trời $T+2$ (gồm lớp tuyến tính $64 \to 32$, hàm ReLU và lớp tuyến tính $32 \to 3$ tại chỉ số tầng mặt $0$):

$$
\begin{aligned}
\mathbf{g}_t &= \mathbf{W}_{ih}\mathbf{x}_t + \mathbf{b}_{ih} + \mathbf{W}_{hh}\mathbf{h}_{t-1} + \mathbf{b}_{hh} = [\mathbf{z}_i;\, \mathbf{z}_f;\, \mathbf{z}_g;\, \mathbf{z}_o] \\
\mathbf{i}_t &= \sigma(\mathbf{z}_i), \quad \mathbf{f}_t = \sigma(\mathbf{z}_f), \quad \tilde{\mathbf{c}}_t = \tanh(\mathbf{z}_g), \quad \mathbf{o}_t = \sigma(\mathbf{z}_o) \\
\mathbf{c}_t &= \mathbf{f}_t \odot \mathbf{c}_{t-1} + \mathbf{i}_t \odot \tilde{\mathbf{c}}_t, \quad \mathbf{h}_t = \mathbf{o}_t \odot \tanh(\mathbf{c}_t) \\
\hat{y}_{\theta_1, T+2} &= \theta_{1, t} + \left(\mathbf{W}_{\text{head2}} \cdot \max\!\left(0,\ \mathbf{W}_{\text{head1}}\mathbf{h}_7^{(1)} + \mathbf{b}_{\text{head1}}\right) + \mathbf{b}_{\text{head2}}\right)_{[0]}
\end{aligned}
$$

```mermaid
flowchart LR
    CACHE["Bộ nhớ đệm cục bộ trên mỗi máy ảo Spark (Khởi tạo lười đơn thực thể)"] -->|"Kiểm tra toàn vẹn SHA-256 trước khi nạp"| REG["Sổ đăng ký mô hình (4 bộ trọng số đã khóa)"]
    REG --> E1["Bộ duyệt cây Random Forest trực tiếp (60 cây, 169,4 MB)"]
    REG --> E2["Bộ duyệt cây Random Forest phần dư (60 cây, 111,1 MB)"]
    REG --> E3["Bộ suy luận LSTM phần dư đa nhánh trên JVM (1,31 MB)"]
    REG --> E4["Bộ suy luận tuyến tính phần dư độ phức tạp O(1) (2,7 KB)"]
    E1 --> ROUTER["Bộ định tuyến dự báo theo tầng đất và chân trời"]
    E2 --> ROUTER
    E3 --> ROUTER
    E4 --> ROUTER
    ROUTER --> MAT["Ma trận dự báo 3x3 cho 3 tầng đất tại T+1, T+2, T+3"]
```

*Hình 3.3. Quy trình kiểm định SHA-256, nạp mô hình đơn thực thể và định tuyến suy luận lai trên JVM.*

Để bảo đảm an toàn khởi tạo trong môi trường đa luồng trên các nút thực thi Spark, bộ nhớ đệm cục bộ sử dụng tham chiếu nguyên tử kết hợp khóa kiểm tra hai lần nhằm bảo đảm mỗi JVM chỉ giải mã bộ trọng số một lần duy nhất và tái sử dụng cho mọi vi lô tiếp theo. Trước khi nạp bất kỳ mô hình nào vào bộ nhớ, sổ đăng ký mô hình tính toán mã băm SHA-256 của tệp trọng số trên đĩa và đối chiếu nghiêm ngặt với giá trị chuẩn trong hợp đồng cấu hình; nếu phát hiện sai lệch dù chỉ một bit, quá trình khởi tạo lập tức dừng khẩn cấp với ngoại lệ bảo mật để ngăn chặn suy luận bằng mô hình bị hỏng hoặc bị thay thế trái phép. Kết quả tổng hợp bảng định tuyến lai $3 \times 3$ cùng ngưỡng kiểm thử tương đương số học giữa Python và JVM (được kiểm chứng tự động qua bộ kiểm thử đơn vị JUnit trên tập hồi quy chuẩn) được trình bày tại Bảng 3.9.

| Mục tiêu dự báo | Mô hình được chọn trên tập kiểm định | Bộ suy luận JVM đảm nhiệm | Dung lượng trọng số trên đĩa | Ngưỡng tương đương số học Python–JVM |
| :--- | :--- | :--- | :--- | :--- |
| Tầng $0\text{--}7\ \text{cm}$ tại $T+1$ | Random Forest phần dư | Bộ duyệt cây quyết định phần dư (chỉ số `0`) | $\sim 111{,}1\ \text{MB}$ ($60$ cây) | Sai lệch tuyệt đối $< 10^{-4}$ |
| Tầng $0\text{--}7\ \text{cm}$ tại $T+2$ | LSTM phần dư đa nhánh chân trời | Bộ suy luận LSTM phần dư trên JVM | $\sim 1{,}31\ \text{MB}$ (tệp đối chiếu PyTorch $248{,}7\ \text{KB}$) | Sai lệch tuyệt đối $< 10^{-5}$ |
| Tầng $0\text{--}7\ \text{cm}$ tại $T+3$ | Hồi quy tuyến tính phần dư Ridge | Bộ tích vô hướng tuyến tính $55$ biến | $\sim 2{,}7\ \text{KB}$ | Sai lệch tuyệt đối $< 10^{-7}$ |
| Tầng $7\text{--}28\ \text{cm}$ tại $T+1, T+2, T+3$ | Random Forest trực tiếp | Bộ duyệt cây quyết định trực tiếp (chỉ số `1, 4, 7`) | $\sim 169{,}4\ \text{MB}$ ($60$ cây) | Sai lệch tuyệt đối $< 10^{-4}$ |
| Tầng $28\text{--}100\ \text{cm}$ tại $T+1, T+2, T+3$ | Random Forest phần dư | Bộ duyệt cây quyết định phần dư (chỉ số `2, 5, 8`) | $\sim 111{,}1\ \text{MB}$ ($60$ cây) | Sai lệch tuyệt đối $< 10^{-4}$ |

*Bảng 3.9. Cấu trúc định tuyến suy luận lai $3 \times 3$, đặc tả trọng số và ngưỡng kiểm định tương đương số học trên JVM.*

Bên cạnh ưu thế về tính xác định và khả năng chạy nhẹ trên CPU không cần GPU, tầng suy luận JVM hiện có ba giới hạn triển khai đáng chú ý. Thứ nhất, hai tệp JSON biểu diễn cây quyết định Random Forest chiếm tổng dung lượng khoảng $280{,}5\ \text{MB}$ trên đĩa, tạo áp lực cấp phát bộ nhớ heap đáng kể khi giải mã trên từng máy ảo thực thi. Thứ hai, bộ định tuyến dù đọc cấu hình YAML khi khởi tạo nhưng phương thức thực thi vẫn ánh xạ cứng vị trí mảng của hai bộ cây và phụ thuộc vào tham số đầu vào truyền sẵn cho hai ô dự báo của tầng mặt tại $T+2$ và $T+3$. Thứ ba, phần suy luận LSTM thực tế trong sổ đăng ký dùng phép nhân ma trận thuần Java thay vì thực thi đồ thị tính toán gốc của Deeplearning4J.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận cách trình bày mối quan hệ giữa kiến trúc mẫu Deeplearning4J 1.0.0-M2.1 và bộ suy luận ma trận thuần Java nhằm bảo đảm độ tương đương số học dưới 10^-5 trên môi trường CPU.]`

---

### 3.3.3. Mô-đun cân bằng nước FAO-56 và bộ quy tắc khuyến nghị tưới thông minh

Dự báo độ ẩm đất chỉ phát huy giá trị thực tiễn khi được chuyển hóa thành khuyến nghị tưới tiêu định lượng phù hợp với đặc thù canh tác lúa nước vùng ĐBSCL, đặc biệt là kỹ thuật tưới ngập khô xen kẽ (AWD) giúp tiết kiệm nước tưới và giảm phát thải khí nhà kính `[CẦN TRÍCH DẪN: Lampayan et al. / Hướng dẫn kỹ thuật AWD của Viện Nghiên cứu Lúa Quốc tế IRRI; Allen et al. 1998 FAO-56]`. Trong hệ thống hiện tại, logic thủy nông FAO-56 và quy tắc khuyến nghị tưới được triển khai ở hai tầng tương ứng với hai ngữ cảnh vận hành khác nhau.

Ở tầng lõi khuyến nghị chuẩn hóa trên JVM, mô-đun ước lượng tưới đọc hồ sơ nông học cho giống lúa `OM5451` trồng trên đất phù sa với độ sâu vùng rễ hiệu dụng $D_r = 0{,}3\ \text{m}$, điểm héo vĩnh viễn $\theta_{\text{WP}} = 0{,}18\ \text{m}^3/\text{m}^3$, ngưỡng suy giảm ẩm độ cho phép $\theta_{\text{MAD}} = 0{,}28\ \text{m}^3/\text{m}^3$, dung ẩm đồng ruộng $\theta_{\text{FC}} = 0{,}38\ \text{m}^3/\text{m}^3$, độ bão hòa $\theta_{\text{sat}} = 0{,}52\ \text{m}^3/\text{m}^3$, hiệu suất tưới mặt $\eta = 0{,}75$, định mức cấp nước tối đa cho một lần tưới $I_{\max} = 45{,}0\ \text{mm}$ và số ngày rút nước khô tối đa theo chu kỳ AWD là $5$ ngày. Bộ suy luận lấy giá trị dự báo của tầng rễ hoạt động tại chân trời $T+2$ ($\hat{y}_{\theta_2, T+2}$) làm độ ẩm đại diện $\theta_{\text{root}}$. Khi $\theta_{\text{root}} < \theta_{\text{MAD}}$, hệ thống phát lệnh kích hoạt tưới và tính định mức lượng nước bù cần cấp lên mặt ruộng có xét tới hiệu suất tưới $\eta$:

$$
I_{\text{rec}} = \min\!\left(I_{\max},\ \frac{1000 \cdot D_r \cdot \max\!\left(0,\, \theta_{\text{FC}} - \theta_{\text{root}}\right)}{\eta}\right) \quad (\text{mm})
$$

Ngược lại, nếu $\theta_{\text{root}} \ge \theta_{\text{MAD}}$, mô-đun duy trì trạng thái theo dõi chu kỳ phơi khô an toàn với lượng nước tưới khuyến nghị bằng $0{,}0\ \text{mm}$.

Ở tầng mô phỏng động lực học cân bằng nước ba lớp (triển khai song song trong cả trình mô phỏng mạng $42$ trạm bằng Python và dịch vụ máy chủ Node.js), hệ thống mô phỏng diễn biến ẩm độ theo từng bước thời gian $\Delta t$ (giờ) cho hai nhóm đất đặc trưng của vùng nghiên cứu: đất phù sa ngọt ven sông ($\theta_{\text{sat}} = 0{,}48$, $\theta_{\text{FC}} = 0{,}38$, $\theta_{\text{WP}} = 0{,}18\ \text{m}^3/\text{m}^3$, tốc độ thấm $15{,}0\ \text{mm/ngày}$) và đất phèn/sét nặng ($\theta_{\text{sat}} = 0{,}52$, $\theta_{\text{FC}} = 0{,}42$, $\theta_{\text{WP}} = 0{,}22\ \text{m}^3/\text{m}^3$, tốc độ thấm $8{,}0\ \text{mm/ngày}$), với hệ số cây trồng cố định $K_c = 1{,}15$ và tỷ lệ suy giảm cho phép $p = 0{,}25$. Mô-đun tính hệ số căng thẳng nước $K_s$ tuyến tính dựa trên độ ẩm tầng rễ $\theta_2$ nằm giữa $\theta_{\text{WP}}$ và ngưỡng tới hạn $\theta_{\text{crit}} = \theta_{\text{WP}} + (1 - p)(\theta_{\text{FC}} - \theta_{\text{WP}})$, từ đó xác định lượng bốc thoát hơi nước thực tế $ET_c = K_c K_s ET_0$ (với $ET_0$ trong mô-đun mô phỏng dùng công thức kinh nghiệm hiệu chỉnh theo độ ẩm tương đối và tốc độ gió, giới hạn trong $[0{,}2;\ 8{,}5]\ \text{mm/ngày}$). Dòng nước đầu vào gồm lượng mưa hữu hiệu $P_{\text{eff}} = \max(0,\, P - 0{,}5\ \text{mm})$ cộng lượng tưới thực địa; lượng mất nước $ET_c$ được phân bổ vào ba tầng đất có bề dày $70\ \text{mm}$, $210\ \text{mm}$ và $720\ \text{mm}$ theo tỷ lệ $45\%$, $45\%$ và $10\%$; lượng nước dư vượt $\theta_{\text{FC}}$ thấm tuần tự xuống tầng kế tiếp theo hệ số cố định $50\%$ từ tầng $1$ xuống tầng $2$, $40\%$ từ tầng $2$ xuống tầng $3$ và $20\%$ thoát nước sâu tầng $3$, còn phần vượt $\theta_{\text{sat}}$ ở tầng mặt chuyển thành chảy tràn bề mặt. Chỉ số độ ẩm vùng rễ tích hợp được tính theo tổng có trọng số của ba tầng:

$$
\theta_{\text{rz}} = 0{,}25 \cdot \theta_1 + 0{,}55 \cdot \theta_2 + 0{,}20 \cdot \theta_3
$$

Quá trình đối chiếu mã nguồn cho thấy hệ thống hiện tồn tại ba bộ ngưỡng và quy tắc khuyến nghị khác nhau giữa các phân hệ, được tổng hợp minh bạch tại Bảng 3.10.

| Phân hệ thực thi | Đại lượng đánh giá độ ẩm vùng rễ | Ngưỡng khẩn cấp | Ngưỡng cảnh giác | Ngưỡng ổn định | Công thức tính định mức tưới ($\text{mm}$) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Lõi khuyến nghị trên JVM | Dự báo tầng $7\text{--}28\ \text{cm}$ tại $T+2$ | $< 0{,}28$ | Không tách riêng | $\ge 0{,}28$ | $\min(45{,}0,\ 1000 \cdot 0{,}3 \cdot (\theta_{\text{FC}} - \theta_{\text{root}}) / 0{,}75)$ |
| Mô-đun cân bằng nước $3$ tầng (Python và Node.js) | $0{,}25\,\theta_1 + 0{,}55\,\theta_2 + 0{,}20\,\theta_3$ | $< 0{,}24$ | $[0{,}24,\, 0{,}30)$ | $\ge 0{,}30$ | Khẩn cấp: $(\theta_{\text{FC}} - \theta_{\text{rz}}) \times 280$; Cảnh giác: $0$ (Python) hoặc $12{,}0$ (Node.js) |
| Bộ điều phối kịch bản và van SCADA trên Node.js | $0{,}25\,\theta_1 + 0{,}55\,\theta_2 + 0{,}20\,\theta_3$ (hoặc $0{,}25 / 0{,}50 / 0{,}25$ khi cấp cho trợ lý AI) | $< 0{,}25$ | $[0{,}25,\, 0{,}30)$ | $\ge 0{,}30$ | Theo thổ nhưỡng tỉnh: An Giang nhân $280$ kẹp $[18, 30]$; Đồng Tháp nhân $320$ kẹp $[28, 42]$ |

*Bảng 3.10. Tổng hợp đối chiếu thông số vùng rễ, ngưỡng phân loại trạng thái và công thức định mức tưới giữa các phân hệ.*

Về mặt giả định và hạn chế nông học, hồ sơ thông số đất phù sa phục vụ lõi khuyến nghị hiện được đánh dấu là chưa qua hiệu chuẩn thực địa; mô-đun cân bằng nước cố định hệ số cây trồng $K_c = 1{,}15$ trong suốt chu kỳ sinh trưởng thay vì biến thiên theo từng giai đoạn mạ, đẻ nhánh, làm đòng và chín; đồng thời, các hệ số thấm nối tầng ($50\% / 40\% / 20\%$) và ngưỡng suy giảm $p = 0{,}25$ là các giả định mô phỏng đơn giản hóa. Ngoài ra, sự chưa đồng nhất giữa công thức $ET_0$ trong đường ống trích xuất đặc trưng với công thức kinh nghiệm trong mô-đun mô phỏng thời gian thực, cũng như độ chênh giữa ba mức ngưỡng cảnh báo ($0{,}28$, $0{,}24$ và $0{,}25\ \text{m}^3/\text{m}^3$) cần được thống nhất trước khi đưa vào vận hành sản xuất thực địa.

> **[Kiểm tra tuân thủ — Mục 3.3]**: Mục 3.3 đã trình bày rõ lý do khoa học của học phần dư và điều kiện so sánh công bằng giữa mô hình bảng và mô hình chuỗi; giữ nguyên toàn bộ siêu tham số thực tế và sai lệch cấu hình rừng ngẫu nhiên ($60$ cây so với $100$ cây); phân tách rạch ròi lớp thiết kế mẫu Deeplearning4J và bộ suy luận thuần JVM; minh bạch hóa giả định chưa hiệu chuẩn và sự bất nhất ngưỡng FAO-56/AWD giữa ba phân hệ; không đưa kết quả thực nghiệm của Chương 4.

---

## 3.4. Xây dựng nền tảng giám sát và điều khiển trực quan

### 3.4.1. Dịch vụ máy chủ Node.js Express và cơ chế đẩy dữ liệu thời gian thực qua giao thức SSE

Nền tảng phần mềm phục vụ cán bộ thủy nông được xây dựng bằng Node.js `v22.16.0` và Express `^4.21.2` hoạt động trên cổng dịch vụ `3000`. Kiến trúc máy chủ được phân tách thành lớp định tuyến giao diện lập trình ứng dụng (API), lớp điều khiển nghiệp vụ, lớp lưu trữ trạng thái và dịch vụ cảnh báo qua Telegram Bot. Để đáp ứng yêu cầu vận hành an toàn của dịch vụ web, máy chủ thiết lập hai điểm kiểm tra trạng thái sẵn sàng tách biệt cho nhóm web và nhóm xử lý nền, đồng thời xử lý tín hiệu dừng tiến trình để đóng kết nối cơ sở dữ liệu gọn gàng trước khi ngắt máy chủ HTTP.

Ở tầng lưu trữ, nhằm khắc phục nhược điểm mất trạng thái van tưới và lịch sử vận hành khi khởi động lại máy chủ trong bộ nhớ RAM thuần túy, hệ thống tích hợp cơ sở dữ liệu quan hệ nhúng SQLite thông qua mô-đun chuẩn của Node.js với chế độ ghi nhật ký trước khi ghi (WAL) và mức đồng bộ chuẩn tại tệp cơ sở dữ liệu cục bộ. Cơ sở dữ liệu gồm bốn bảng chính là trạng thái van từng ô, trạng thái ẩm độ đất ba tầng, lịch sử sự kiện tưới (đánh chỉ mục theo mã ô và thời gian tạo giảm dần) và cấu hình hệ thống. Khi khởi động lại, quy trình phục hồi tự động nạp lại thiết lập chế độ dữ liệu, độ ẩm đất gần nhất và kiểm tra các van đang mở: nếu thời gian dự kiến kết thúc vẫn còn hiệu lực, bộ đếm tưới tiếp tục chạy nốt phần còn lại; nếu phiên tưới đã kết thúc trong thời gian máy chủ ngừng hoạt động, hệ thống tự động bơm nốt phần nước còn thiếu vào mô hình vật lý, khóa van và ghi nhận sự kiện phục hồi khi khởi động. Đối với dữ liệu vi khí hậu trực tuyến, dịch vụ thời tiết truy vấn Open-Meteo API với thời gian lưu đệm $15$ phút cho mỗi tỉnh, áp dụng nhiễu không gian xác định theo chỉ số ô để tạo biến thiên vi khí hậu cục bộ và tự động chuyển về giá trị nền khi mất kết nối mạng.

Cơ chế đẩy dữ liệu thời gian thực lên trình duyệt sử dụng giao thức sự kiện đẩy từ máy chủ (SSE) thay vì hỏi vòng định kỳ nhằm giảm chi phí kết nối HTTP lặp lại trong kịch bản chỉ cần truyền thông một chiều từ máy chủ xuống giao diện hiển thị. Điểm kết nối SSE thiết lập tắt bộ đệm trung gian, cấu hình thời gian tự động kết nối lại `5.000 ms` và gửi gói nhịp giữ kết nối mỗi `15` giây. Khi trình duyệt bị ngắt mạng tạm thời và kết nối lại kèm định danh sự kiện cuối đã nhận, máy chủ đối chiếu số thứ tự tăng dần trong danh sách hàng đợi đầu ra nội bộ để phát lại toàn bộ các bản cập nhật dự báo bị bỏ lỡ kèm cờ đánh dấu bản tin phát lại. Cơ chế này kết hợp với khóa ghi đè theo số phiên bản tăng đơn điệu giúp đồng nhất hóa trạng thái hiển thị trên nhiều trình duyệt đồng thời. Song song đó, dịch vụ Telegram thực hiện thăm dò cập nhật hội thoại mỗi `4` giây để tự động liên kết tài khoản cán bộ kỹ thuật và gửi cảnh báo tức thời khi độ ẩm rơi xuống mức khẩn cấp, khi đóng mở van hoặc khi xuất hiện xâm nhập mặn. Toàn bộ danh mục $21$ điểm truy cập API và $2$ điểm kiểm tra sức khỏe được hệ thống hóa tại Bảng 3.11.

| Nhóm chức năng | Phương thức và nhóm dịch vụ | Chức năng xử lý chính |
| :--- | :--- | :--- |
| Kiểm tra sức khỏe máy chủ | Truy vấn nhóm web và nhóm xử lý nền | Trả về trạng thái sẵn sàng của máy chủ ứng dụng và tầng kết nối |
| Quản lý danh mục ô lưới | Truy vấn danh sách $42$ ô và chi tiết theo mã ô | Cung cấp tọa độ, loại đất, hệ thống kênh rạch (hỗ trợ bộ nhớ đệm ETag $24$ giờ) |
| Truy vấn dự báo và lịch sử | Truy vấn dự báo mới nhất, ảnh chụp $42$ ô (ETag $5$ giây) và chuỗi lịch sử $30\text{--}90$ ngày | Phục vụ hiển thị bản đồ, bảng kiểm tra chi tiết và biểu đồ đối chiếu |
| Kênh đẩy thời gian thực | Kết nối luồng SSE liên tục | Phát sự kiện xác nhận kết nối, nhịp giữ kết nối, cập nhật dự báo, trạng thái van và đổi chế độ |
| Điều phối tưới và van SCADA | Truy vấn ma trận ưu tiên tưới, gửi lệnh đóng mở van, xem lịch sử tưới và xác nhận cảnh báo | Sắp xếp ưu tiên từ khẩn cấp tới ổn định, thực thi chu trình đóng mở van và ghi SQLite |
| Vi khí hậu và mô phỏng kịch bản | Truy vấn thời tiết hiện tại, trạng thái đường ống, tạo phiên bản mô phỏng, đổi chế độ thực hoặc giả lập và kích hoạt $3$ kịch bản cực đoan | Cho phép thử nghiệm hạn hán cực đoan, mưa lớn và xâm nhập mặn hoặc khôi phục thời gian thực |
| Giao tiếp trợ lý AI | Gửi câu hỏi phân tích, lấy gợi ý nhanh theo trạng thái ô và xem trạng thái trợ lý | Thực thi đường ống hỏi đáp an toàn và trả về trích dẫn nguồn phê duyệt |
| Tích hợp Telegram Bot | Kiểm tra cấu hình Bot, gửi tin thử nghiệm, gán mã hội thoại và phát cảnh báo hạn khẩn cấp | Đẩy thông báo vận hành thủy nông ra kênh di động của người quản lý |

*Bảng 3.11. Danh mục $21$ dịch vụ giao diện lập trình ứng dụng và $2$ điểm kiểm tra sức khỏe trên máy chủ Node.js.*

```mermaid
sequenceDiagram
    actor Op as Cán bộ thủy nông
    participant API as Bộ điều khiển lệnh van Express
    participant DS as Bộ quản lý trạng thái và FAO-56
    participant DB as Cơ sở dữ liệu SQLite chế độ WAL
    participant SSE as Bộ phát sự kiện SSE

    Op->>API: Gửi lệnh mở van qua giao thức HTTP POST
    API->>DS: Tính định mức bù ẩm theo thổ nhưỡng tỉnh
    DS->>DB: Lưu trạng thái mở van và ghi lịch sử khởi động
    DS->>SSE: Phát sự kiện mở van tới các trình duyệt
    loop Chu kỳ 1 giây trong 14 giây mô phỏng
        DS->>DS: Bơm xung nước và cập nhật ẩm độ 3 tầng đất
        DS->>DS: Tăng số phiên bản dự báo và áp dụng ghi đè
        DS->>DB: Cập nhật tiến độ van và độ ẩm đất vào SQLite
        DS->>SSE: Phát đồng thời cập nhật dự báo và tiến độ van
    end
    DS->>DB: Tự động khóa van và ghi lịch sử hoàn tất
    DS->>SSE: Phát sự kiện đóng van an toàn
    Note over Op,SSE: Khi kết nối lại, trình duyệt gửi định danh sự kiện cuối để nhận bù bản tin bị lỡ
```

*Hình 3.4. Biểu đồ trình tự điều khiển van mô phỏng, lưu bền vững SQLite chế độ WAL và phát sự kiện thời gian thực qua SSE.*

Bốn hạn chế của tầng máy chủ web cần được công khai rõ ràng. Thứ nhất, các cấu trúc bảng dự báo và hàng đợi đầu ra vẫn lưu trên bộ nhớ RAM và khởi tạo bằng mô hình cân bằng nước nội bộ kết hợp bước suy giảm tuyến tính ước lượng cho hai ngày $T+2$ và $T+3$; chuỗi dữ liệu lịch sử đối chiếu $30\text{--}90$ ngày được sinh bởi hàm giả ngẫu nhiên theo mã ô, còn dịch vụ báo cáo trạng thái đường ống trả về thông lượng Kafka ($512 \pm 3$ bản tin/giây) và độ trễ cơ sở dữ liệu ($11{,}4 \pm 0{,}75\ \text{ms}$) mang tính mô phỏng hiển thị. Thứ hai, thông điệp phản hồi tại các điểm kiểm tra sức khỏe và trạng thái đường ống vẫn ghi nhãn tĩnh cơ sở dữ liệu là PostgreSQL 16 dù tầng lưu trữ thực thi thực tế là SQLite. Thứ ba, các điểm truy cập điều khiển van và chuyển kịch bản hiện mở công khai trên mạng cục bộ với chính sách chia sẻ tài nguyên chéo nguồn mở rộng, chưa cài đặt lớp xác thực danh tính và phân quyền truy cập. Thứ tư, giao thức SSE chỉ truyền tải một chiều từ máy chủ xuống trình duyệt, do đó mọi lệnh tác động đều phải gửi qua yêu cầu HTTP tách biệt.

---

### 3.4.2. Giao diện giám sát bản đồ nhiệt GIS và điều khiển van SCADA

Giao diện người dùng được phát triển theo kiến trúc ứng dụng web một trang dựa trên HTML5, JavaScript thuần túy, bộ khung giao diện Tailwind CSS, thư viện bản đồ GIS Leaflet `1.9.4` và thư viện biểu đồ Chart.js `4.4.1`, tổ chức thành năm phân khu chức năng điều hướng trực tiếp qua địa chỉ băm trên trình duyệt. Phân khu thứ nhất là màn hình tổng quan hiển thị bản đồ giám sát GIS toàn vùng kèm bộ lọc nhanh trạng thái và bảng kiểm tra chi tiết từng ô. Phân khu thứ hai là màn hình tưới tiêu trình bày ma trận ưu tiên hành động và hộp thoại điều phối lệnh van hàng loạt. Phân khu thứ ba là màn hình dự báo hiển thị đồ thị chuỗi thời gian từ ngày hiện tại đến $T+3$ theo từng tầng đất hoặc ẩm độ vùng rễ kèm chức năng xuất dữ liệu CSV. Phân khu thứ tư là màn hình lịch sử đối chiếu diễn biến ẩm độ trong $30\text{--}90$ ngày gần nhất cùng các sự kiện mưa và tưới. Phân khu thứ năm là màn hình hệ thống hiển thị sơ đồ chỉ số đường ống và bảng kích hoạt ba kịch bản thời tiết–xâm nhập mặn cực đoan.

Trên thành phần bản đồ GIS, hệ thống tích hợp hai lớp bản đồ nền vệ tinh và địa hình từ dịch vụ Esri cùng bốn lớp phủ chuyên đề có thể bật tắt độc lập. Lớp lưới canh tác vẽ $42$ ô hình chữ nhật kích thước $\pm 0{,}046^\circ$ quanh tâm tọa độ mỗi trạm thí điểm và tô màu phân tầng trực quan theo trạng thái thủy nông: đỏ thẫm cho mức khẩn cấp cần tưới, vàng hổ phách cho mức cảnh giác, xanh lục cho mức ổn định, xanh dương khi van đang cấp nước hoặc đất bão hòa, và tím khi bị khóa an toàn do xâm nhập mặn. Lớp hành lang thủy lợi biểu diễn $5$ tuyến dẫn nước trọng yếu của khu vực nghiên cứu gồm sông Tiền, sông Hậu, kênh Vĩnh Tế, kênh Thoại Hà và kênh Nguyễn Văn Tiếp. Lớp trạm cảm biến đặt biểu tượng phần cứng đồ họa vector tại tâm mỗi ô với cơ chế hiển thị nhãn thông minh tự động ẩn bớt ở góc nhìn toàn vùng và chỉ hiện thông số chi tiết khi mức thu phóng đạt từ $11$ trở lên hoặc khi ô đang được chọn. Khi người dùng phóng to tới mức thu phóng từ $12$ trở lên, lớp mạng cảm biến nội ô tự động kích hoạt để hiển thị $6$ điểm cảm biến phân tán bên trong ranh giới của mỗi ô canh tác.

Quy trình điều khiển van SCADA mô phỏng cho phép cán bộ vận hành gửi lệnh mở hoặc đóng van cho từng ô ruộng. Khi nhận lệnh mở, hệ thống giả định lưu lượng bơm đạt $120{,}0\ \text{m}^3/\text{giờ}$ và tự động tính định mức nước bù dựa trên thổ nhưỡng đặc thù của từng tỉnh: các ô ở An Giang hướng tới mức ẩm mục tiêu $0{,}36\ \text{m}^3/\text{m}^3$ với hệ số nhân $280$ và giới hạn trong khoảng $[18,\, 30]\ \text{mm}$, còn các ô ở Đồng Tháp hướng tới mức $0{,}40\ \text{m}^3/\text{m}^3$ với hệ số nhân $320$ và giới hạn trong khoảng $[28,\, 42]\ \text{mm}$. Nhằm giúp người vận hành quan sát trực quan phản ứng thấm nước qua ba tầng đất mà không phải chờ $90\text{--}210$ phút như thời gian tưới thực địa, máy chủ thực hiện nén thời gian chu kỳ tưới thành $14$ giây mô phỏng với nhịp cập nhật mỗi $1$ giây, đẩy đồng thời biến động ẩm độ qua SSE trước khi tự động ngắt van an toàn ngay khi đạt đủ định mức. Đặc biệt, khi kích hoạt kịch bản xâm nhập mặn với độ mặn nước kênh đạt $3{,}20\ \text{g/L}$, máy chủ tự động xóa toàn bộ bộ đếm thời gian và cưỡng bức đóng khẩn cấp tất cả các van đang mở kèm cảnh báo Telegram để ngăn nước mặn xâm nhập đồng ruộng.

Kiểm toán tầng giao diện ghi nhận năm giới hạn kỹ thuật thực tế. Thứ nhất, bản đồ hiển thị phân bố ẩm độ dưới dạng lưới ô rời rạc tô màu theo ngưỡng trạng thái thay vì áp dụng thuật toán nội suy nhiệt liên tục như Kriging hay nội suy nghịch đảo khoảng cách. Thứ hai, thao tác đóng mở van SCADA chỉ tác động tới mô hình vật lý và cơ sở dữ liệu trong ứng dụng web, chưa truyền xung điều khiển xuống thiết bị đóng cắt vật lý hoặc nút phần cứng Wokwi ESP32. Thứ ba, vị trí $6$ cảm biến nội ô và tọa độ $5$ tuyến kênh rạch được tạo lập theo quy tắc hình học lập trình sẵn trên mặt phẳng bản đồ. Thứ tư, giao diện phụ thuộc hoàn toàn vào kết nối Internet để tải thư viện Tailwind CSS, Leaflet, Chart.js, phông chữ và lớp nền bản đồ Esri từ máy chủ phân phối nội dung bên ngoài. Thứ năm, trong hàm xử lý cập nhật dự báo từ SSE của giao diện web, thao tác thay đổi kiểu tô màu trực tiếp trên đối tượng điểm đánh dấu biểu tượng có thể phát sinh lỗi cục bộ nếu không thực hiện vẽ lại toàn bộ lớp lưới.

---

### 3.4.3. Tích hợp trợ lý phân tích dữ liệu Sentinel Assistant

Nhằm hỗ trợ cán bộ thủy nông giải thích nguyên nhân khuyến nghị tưới và tra cứu kiến thức canh tác lúa ĐBSCL bằng tiếng Việt tự nhiên mà vẫn kiểm soát chặt chẽ rủi ro ảo giác thông tin hoặc lộ lọt cấu hình hệ thống, nền tảng tích hợp trợ lý AI mang tên Sentinel Assistant theo kiến trúc phòng thủ nhiều lớp gồm $7$ tầng kiểm soát và tuân thủ nghiêm ngặt $4$ bất biến an toàn. Bốn bất biến an toàn cốt lõi bao gồm: tuyệt đối không để lộ khóa API, token hay biến môi trường ở mọi tầng xử lý; chỉ truy xuất tri thức từ $9$ tài liệu Markdown nằm trong danh sách trắng đã qua kiểm định mã băm SHA-256; chỉ đọc dữ liệu trạng thái tóm tắt an toàn của ô ruộng mà không ghi đè cơ sở dữ liệu; và giữ vững ranh giới tham mưu khi tuyệt đối không cho phép trợ lý tự ý đóng mở van thực địa hoặc khẳng định van đã vận hành ngoài đồng.

```mermaid
flowchart TD
    Q["Câu hỏi người dùng gửi tới trợ lý AI"] --> L1["Tầng 1–2: Kiểm tra độ dài dưới 800 ký tự, giới hạn 20 lượt/phút và tối đa 2 luồng đồng thời"]
    L1 -->|"Phát hiện dấu hiệu trích xuất bí mật hoặc tấn công chèn lệnh"| B1["Chặn tức thì trước khi gọi mô hình ngôn ngữ"]
    L1 -->|"Chủ đề ngoài phạm vi thủy nông ĐBSCL"| B2["Từ chối do ngoài phạm vi chuyên môn"]
    L1 -->|"Hợp lệ"| L3["Tầng 3: Xác thực mã ô trong 42 ô thí điểm"]
    L3 --> L4["Tầng 4–5: Truy xuất tối đa 3 đoạn tri thức từ 9 tài liệu kiểm định SHA-256"]
    L4 -->|"Không tìm thấy ngữ cảnh chuyên ngành phù hợp"| AB["Tự động từ chối trả lời do thiếu dữ liệu phê duyệt"]
    L4 -->|"Cách ly ngữ cảnh bằng các thẻ XML phân tách vai trò"| L6{"Có sẵn khóa API Gemini?"}
    L6 -->|"Có"| GEM["Gọi Google Gemini 1.5 Flash (nhiệt độ 0,2, tối đa 700 token, chờ 10 giây)"]
    L6 -->|"Không có khóa hoặc lỗi mạng"| DET["Chuyển sang bộ tổng hợp tất định nội bộ"]
    GEM --> L7["Tầng 6–7: Làm sạch ký hiệu LaTeX và quét chặn bí mật đầu ra"]
    DET --> L7
    L7 -->|"An toàn"| RESP["Trả lời kèm danh mục nguồn trích dẫn và ghi nhật ký băm phiên"]
    L7 -->|"Phát hiện mẫu chuỗi nhạy cảm"| FC["Hủy toàn bộ phản hồi theo cơ chế đóng an toàn"]
```

*Hình 3.5. Kiến trúc phòng thủ bảy tầng, cách ly ngữ cảnh XML và cơ chế dự phòng tất định của Sentinel Assistant.*

Cụ thể, ở hai tầng tiền kiểm tra đầu vào, bộ lọc bảo mật từ chối các câu hỏi vượt quá $800$ ký tự Unicode (trả mã HTTP `413`), giới hạn tối đa $20$ yêu cầu mỗi phút và $2$ yêu cầu xử lý song song trên mỗi phiên làm việc (trả mã HTTP `429`), đồng thời áp dụng các biểu thức chính quy để chặn ngay lập tức các nỗ lực thăm dò khóa API, trích xuất câu lệnh hệ thống, chèn mã độc hoặc hỏi các chủ đề ngoài phạm vi nông nghiệp ĐBSCL mà không tiêu tốn lượt gọi tới mô hình ngôn ngữ lớn. Khi câu hỏi vượt qua kiểm tra hợp lệ, bộ truy xuất tri thức tách các đoạn văn bản từ $9$ tài liệu nguồn theo đề mục, chuẩn hóa chữ thường song song cả dạng có dấu và không dấu tiếng Việt, loại bỏ từ dừng và chấm điểm tương đồng dựa trên tần suất từ khóa có cộng thưởng $+2{,}0$ cho thuật ngữ thủy nông chuyên ngành và $+3{,}0$ khi khớp chính xác cụm từ, rồi chuẩn hóa điểm theo căn bậc hai độ dài từ vựng của đoạn văn bản.

Để ngăn chặn tấn công chèn chỉ thị gián tiếp qua văn bản đầu vào, bộ xây dựng ngữ cảnh đóng gói tách biệt quy tắc hệ thống, ảnh chụp số liệu hiện hành của ô ruộng, tối đa $3$ đoạn tri thức truy xuất được và câu hỏi gốc của người dùng vào các khối thẻ XML độc lập, đồng thời danh sách nguồn trích dẫn do máy chủ quản lý hoàn toàn mà mô hình ngôn ngữ không thể tự tạo mới. Nếu biến môi trường chứa khóa API khả dụng, máy chủ gửi yêu cầu HTTPS tới mô hình Google Gemini 1.5 Flash với tham số nhiệt độ $0{,}2$, tối đa $700$ token đầu ra và thời gian chờ tối đa $10$ giây; nếu không có khóa hoặc gọi API gặp lỗi hay hết thời gian chờ, hệ thống chuyển mượt sang bộ tổng hợp tất định nội bộ nhằm bảo đảm tính sẵn sàng. Cuối cùng, câu trả lời đi qua bộ lọc loại bỏ ký hiệu toán học thô để hiển thị tiếng Việt tự nhiên và bộ quét đầu ra theo nguyên tắc đóng an toàn: nếu phát hiện bất kỳ mẫu chuỗi tương tự khóa bí mật nào, toàn bộ câu trả lời bị hủy bỏ ngay lập tức, đồng thời nhật ký kiểm toán chỉ ghi nhận mã băm SHA-256 rút gọn $12$ ký tự của phiên làm việc thay vì lưu nội dung câu hỏi thô.

| Thành phần cấu hình | Tham số cài đặt và vận hành thực tế | Ý nghĩa kiểm soát an toàn và hiệu năng |
| :--- | :--- | :--- |
| Mô hình ngôn ngữ và chế độ dự phòng | Google Gemini 1.5 Flash (nhiệt độ `0,2`, giới hạn `700` token, hết giờ sau `10` giây) hoặc bộ tổng hợp tất định nội bộ | Cân bằng tính linh hoạt ngôn ngữ với khả năng hoạt động ngoại tuyến không phụ thuộc mạng |
| Kiểm soát lưu lượng và kích thước | Độ dài tối đa `800` ký tự Unicode; giới hạn `20` lượt/phút và tối đa `2` yêu cầu đồng thời mỗi phiên | Phòng chống tấn công làm ngập tài nguyên và tràn ngữ cảnh |
| Kho tri thức phê duyệt | `9` tài liệu Markdown về tổng quan hệ thống, hợp đồng dữ liệu, mô hình, từ điển đặc trưng, giải thích dự báo, chính sách tưới, kiến trúc, hỏi đáp và giới hạn | Chỉ sử dụng tri thức đã kiểm định khóa bí mật lúc nạp và đối chiếu mã băm SHA-256 |
| Tham số truy xuất tri thức | Lấy tối đa `3` đoạn; cấu hình JSON khai báo ngưỡng tương đồng tối thiểu `0,45` nhưng mã gọi thực tế dùng `0,25` | Hạn chế bỏ sót đoạn văn phù hợp khi đối sánh từ khóa ngắn |
| Bảo mật đầu ra và nhật ký kiểm toán | Chế độ đóng an toàn khi phát hiện mẫu bí mật; ẩn danh phiên bằng SHA-256 `12` ký tự | Bảo đảm bất biến không lộ bí mật và tuân thủ quyền riêng tư phiên hỏi đáp |

*Bảng 3.12. Tổng hợp cấu hình kỹ thuật, giới hạn tài nguyên và cơ chế bảo mật của Sentinel Assistant.*

Kiểm toán chi tiết mô-đun trợ lý ghi nhận năm giới hạn triển khai hiện tại. Thứ nhất, cơ chế truy xuất tri thức dựa trên đối sánh từ vựng thuần túy chứ chưa sử dụng biểu diễn vector ngữ nghĩa, do đó dễ giảm hiệu quả khi người dùng diễn đạt bằng từ đồng nghĩa không xuất hiện trong tài liệu nguồn. Thứ hai, có sự chênh lệch nhỏ giữa ngưỡng tương đồng tối thiểu khai báo trong tệp cấu hình JSON (`0,45`) và tham số thực tế truyền khi truy vấn (`0,25`). Thứ ba, một số mẫu văn bản trả lời tĩnh trong bộ tổng hợp tất định dự phòng vẫn lưu các thông số mô tả kiến trúc cũ (như mạng cảm biến LoRaWAN, cửa sổ trượt $30$ ngày, PostgreSQL và các chỉ số hiệu năng ghi cứng trong mẫu văn bản tĩnh) chưa được cập nhật đồng bộ với cấu hình thực tế của mô hình mới. Thứ tư, tồn tại lỗi mã hóa ký tự tiếng Việt ở vài chuỗi ký tự kiểm tra trong bộ xây dựng ngữ cảnh có thể làm giảm độ chính xác khi khử dấu đối với ký tự đặc biệt. Thứ năm, khi vận hành ở chế độ Gemini 1.5 Flash, thời gian phản hồi phụ thuộc độ trễ mạng và hạn mức API bên ngoài, đồng thời bộ đếm giới hạn tần suất lưu trên RAM đơn tiến trình và hệ thống xử lý từng câu hỏi độc lập thay vì lưu lịch sử hội thoại nhiều lượt dù cấu hình khai báo tối đa `6` tin nhắn lịch sử.

`[CẦN XÁC MINH TỪ TÁC GIẢ: Xác nhận trình bày kiến trúc lai giữa Gemini 1.5 Flash và bộ dự phòng tất định như hiện trạng mã nguồn, đồng thời không trích dẫn các thông số mô tả cũ ghi cứng trong mẫu trả lời dự phòng.]`

> **[Kiểm tra tuân thủ — Mục 3.4]**: Mục 3.4 đã diễn giải đầy đủ cơ chế vận hành của dịch vụ Node.js Express, cơ sở dữ liệu SQLite chế độ WAL với tính năng tự phục hồi phiên tưới, giao thức SSE hỗ trợ phát lại sự kiện bị lỡ, bản đồ GIS bốn lớp phủ, quy trình nén thời gian SCADA $14$ giây và kiến trúc phòng thủ bảy tầng của Sentinel Assistant; đồng thời minh bạch hóa toàn bộ hạn chế về dữ liệu lịch sử giả lập, nhãn cơ sở dữ liệu chưa khớp, thiếu lớp xác thực API, lỗi tiềm ẩn trên điểm đánh dấu bản đồ và độ lệch thông tin trong mẫu trả lời dự phòng.

---

## Tổng kết Chương 3

Chương 3 đã trình bày hoàn chỉnh thiết kế hệ thống hỗ trợ ra quyết định tưới tiêu thông minh vùng lúa An Giang và Đồng Tháp dựa trên chuỗi dữ liệu khí hậu ERA5-Land, thiết bị biên ESP32 mô phỏng, nền tảng xử lý dữ liệu lớn Apache Kafka và Apache Spark, các mô hình dự báo đa tầng–đa chân trời cùng bộ suy luận trên JVM kết hợp quy tắc nông học FAO-56 và nền tảng giám sát trực quan. Các lựa chọn kiến trúc đều được lập luận gắn với điều kiện thủy văn, ràng buộc chống rò rỉ dữ liệu thời gian thực và khả năng tái lập số học, đồng thời công khai đầy đủ các giả định đơn giản hóa và những sai khác kỹ thuật ghi nhận qua kiểm toán mã nguồn. Các kết quả huấn luyện, đánh giá định lượng sai số dự báo, kiểm toán bảo toàn khối lượng nước và kiểm thử thông lượng xử lý của hệ thống trên tập kiểm thử độc lập `2024–2025` sẽ được trình bày chi tiết trong Chương 4.
