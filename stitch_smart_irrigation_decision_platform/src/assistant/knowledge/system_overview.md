# Tổng Quan Hệ Thống Nền Tảng Thủy Nông Thông Minh ĐBSCL ## 1. Bối Cảnh và Mục Tiêu Đề Tài
Vùng Đồng bằng sông Cửu Long (ĐBSCL), đặc biệt là các vùng trọng điểm lúa tại An Giang và Đồng Tháp, đối mặt với thách thức kép: biến đổi khí hậu gây hạn hán cục bộ và xâm nhập mặn theo chu kỳ triều cường trên hệ thống sông Tiền và sông Hậu. Hệ thống **Mekong Smart Irrigation Decision Support Platform** được xây dựng nhằm cung cấp giải pháp hỗ trợ ra quyết định (Decision Support System - DSS) khoa học, tối ưu hóa nguồn nước tưới cho lúa theo tiêu chuẩn nông nghiệp chính xác:
- **Thu thập dữ liệu cảm biến thực địa (Machine A - Sensor Edge Node)**: Mô phỏng mạng lưới 42 trạm quan trắc LoRaWAN tại các ô canh tác lúa mẫu ở An Giang và Đồng Tháp.
- **Xử lý dữ liệu phân tán & Học máy (Machine B - Stream & Inference Server)**: Ứng dụng Apache Kafka, Apache Spark Structured Streaming và Deeplearning4j (DL4J).
- **Hỗ trợ điều phối tưới thông minh**: Cung cấp dự báo độ ẩm đất 3 tầng rễ theo đường chân trời T+1, T+2, T+3 ngày và ma trận tưới ngập khô xen kẽ (AWD). ## 2. Chuỗi Đường Ống Dữ Liệu Cốt Lõi
Chuỗi xử lý dữ liệu thời gian thực được vận hành liên tục qua 6 chặng:
1. **Edge Telemetry**: Node cảm biến phát sinh dữ liệu đo đạc (nhiệt độ, ẩm độ, lượng mưa, độ mặn) đóng gói chuẩn schema `telemetry.v1.json`.
2. **Kafka Message Broker**: Kênh đệm chịu tải cao, topic `telemetry.v1`, chia 3 partitions với khóa phân vùng theo `cell_id`.
3. **Spark Micro-batch Processing**: Tổng hợp trượt theo chu kỳ, đối chiếu với mô hình toán học bốc thoát hơi nước FAO-56 Penman-Monteith.
4. **DL4J Neural Inference**: Nạp chuỗi lịch sử 30 ngày để dự báo đồng thời 9 giá trị độ ẩm thể tích đất tương lai.
5. **PostgreSQL Persistence & Outbox**: Ghi nhận dự báo vào bảng `predictions` và tạo thông báo atomic qua Transactional Outbox Pattern.
6. **Web Dashboard & Sentinel Assistant**: Phục vụ giao diện điều hành trực quan với SSE thời gian thực và trợ lý giải thích quyết định hỗ trợ bởi LLM.\n