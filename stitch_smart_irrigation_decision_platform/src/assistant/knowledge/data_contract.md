# Hợp Đồng Dữ Liệu (Data Contracts) ## 1. Hợp Đồng Telemetry v1 (telemetry.v1.json)
Mỗi sự kiện đo đạc từ trạm cảm biến LoRaWAN gửi về Kafka có cấu trúc:
- `protocol_version`: Phiên bản schema (mặc định: `1.0.0`).
- `device_id`: Định danh trạm vật lý (ví dụ: `NODE_AG_001`).
- `cell_id`: Mã định danh ô canh tác nông học (ví dụ: `CELL_022`).
- `sequence`: Số thứ tự gói tin đơn điệu tăng dần (Monotonic counter), dùng phát hiện thất thoát gói.
- `run_id`: Định danh phiên hoạt động của thiết bị edge.
- `timestamp`: Thời điểm đo theo chuẩn UTC ISO-8601.
- `metrics`: - `soil_moisture_surface`: Độ ẩm thể tích tầng mặt 0-5 cm (%). - `soil_moisture_rootzone`: Độ ẩm thể tích tầng rễ 7-28 cm (%). - `soil_moisture_deep`: Độ ẩm thể tích tầng sâu 28-100 cm (%). - `soil_temperature`: Nhiệt độ đất tại tầng rễ (°C). - `conductivity_ec`: Độ dẫn điện trong dung dịch đất (dS/m). - `salinity_gl`: Độ mặn nước mặt đo tại kênh dẫn (g/L). - `battery_mv`: Điện áp pin mặt trời cung cấp cho node (mV). ## 2. Hợp Đồng Heartbeat v1 (heartbeat.v1.json)
Phát định kỳ 30 giây một lần để giám sát tính sống còn (Liveness) của trạm cảm biến:
- `uptime_seconds`: Tổng thời gian hoạt động tính từ lúc khởi động.
- `monotonic_time_ms`: Thời gian đồng hồ đơn điệu chống trôi giờ NTP.
- `events_emitted_counter`: Tổng số sự kiện telemetry đã phát sinh.
- `events_dropped_counter`: Số sự kiện bị hủy bỏ do hàng đợi tràn (Overflow policy).
- `watermark_lag_ms`: Độ trễ truyền dẫn đo từ sensor đến trạm thu. ## 3. Hợp Đồng Dự Báo (predictions schema)
Kết quả suy luận từ mô hình mạng nơ-ron:
- `prediction_event_id`: Khóa chính định danh duy nhất của dự báo.
- `cell_id`: Ô canh tác tương ứng.
- `feature_revision`: Số phiên bản đặc trưng (Revision monotonic).
- `forecast_date`: Ngày dự báo hướng tới (Horizon T+1, T+2, T+3).
- `swvl1_t1, swvl1_t2, swvl1_t3`: Độ ẩm dự báo tầng 1 (0-5 cm).
- `swvl2_t1, swvl2_t2, swvl2_t3`: Độ ẩm dự báo tầng 2 (7-28 cm).
- `swvl3_t1, swvl3_t2, swvl3_t3`: Độ ẩm dự báo tầng 3 (28-100 cm).
- `status`: Phân loại trạng thái (`OPTIMAL`, `WATCH`, `CRITICAL`).
- `recommended_irrigation_mm`: Lượng nước khuyến nghị cần bù đắp (mm).\n