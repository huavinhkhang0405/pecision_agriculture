# Hướng Dẫn Diễn Giải Dự Báo Độ Ẩm ## 1. Xu Thế Suy Giảm Ẩm Độ (Moisture Depletion Curve)
Khi thời tiết không có mưa trong nhiều ngày liên tiếp, độ ẩm tầng rễ suy giảm theo đường cong hàm mũ do bốc thoát hơi nước (ET_0) và thấm sâu:
- **Giai đoạn 1 (T+1)**: Suy giảm nhẹ (1.5 - 2.5% VWC/ngày).
- **Giai đoạn 2 (T+2)**: Suy giảm nhanh nếu nhiệt độ ban ngày >35°°C và độ ẩm không khí thấp.
- **Giai đoạn 3 (T+3)**: Nếu ẩm độ tiến sát ngưỡng 25%, tốc độ thoát hơi nước chậm lại do đất khô cứng, rễ cây bắt đầu xuất hiện dấu hiệu căng thẳng nước (Water Stress). ## 2. Đánh Giá Sai Số Giữa Dự Báo Và Thực Tế
- Hệ thống hỗ trợ so sánh đối chiếu giữa đường cong dự báo của mô hình LSTM và số liệu đo đạc thực tế từ sensor gửi về.
- Sai số trong khoảng ± 2.5% VWC được xem là sai số quan trắc bình thường và mô hình giữ vững độ tin cậy cao (>90%).
- Nếu phát hiện độ ẩm thực tế tụt đột ngột vượt quá 5% so với dự báo mà không có nắng nóng cực đoan, hệ thống sẽ cảnh báo khả năng rò rỉ bờ bao hoặc lỗi cảm biến.\n