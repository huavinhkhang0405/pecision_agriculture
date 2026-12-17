# Test Matrix P4 — Sprint 2

Ma trận các ca kiểm thử biên và trạng thái cho luồng P4 (đã cập nhật theo góp ý review).

| Case_ID | Nhóm ca biên | Bước / Mốc thời gian | ec_w (dS/m) | vwc (m3/m3) | rain (rain_flag) | Kỳ vọng k_on | Kỳ vọng k_off | Kỳ vọng valve_status | Kỳ vọng accumulated_72h (ec_e_72h dS/m) | Kỳ vọng valve_command | Ghi chú |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| P4-01a | A. Debounce ON (OFF -> ON) | T+0s (2026-12-17T09:00:00Z) | 1.0 | 0.24 | FALSE | 1 | 0 | OFF | 1.000 | OFF | Khởi tạo state rỗng (total_dt=0) nên ec_e_72h = ec_w = 1.000 dS/m. Mẫu khô 1/3 (VWC < 0.28) -> k_on=1 (HOLD_OFF_DEBOUNCING_ON). |
| P4-01b | A. Debounce ON (OFF -> ON) | T+10s (2026-12-17T09:00:10Z) | 1.0 | 0.24 | FALSE | 2 | 0 | OFF | 1.000 | OFF | Mẫu khô 2/3 liên tiếp (VWC < 0.28, dt=10s) -> k_on=2 (HOLD_OFF_DEBOUNCING_ON). |
| P4-01c | A. Debounce ON (OFF -> ON) | T+20s (2026-12-17T09:00:20Z) | 1.0 | 0.24 | FALSE | 0 | 0 | ON | 1.000 | ON | Mẫu khô 3/3 liên tiếp (VWC < 0.28, dt=10s) -> bật van ON và reset k_on=0 (DEBOUNCE_ON). |
| P4-02 | A. Hysteresis | T+30s (2026-12-17T09:00:30Z) | 1.1 | 0.33 | FALSE | 0 | 0 | ON | 1.033 | ON | VWC=0.33 rơi vào vùng trễ [0.28, 0.38) khi đang ON -> giữ nguyên trạng thái ON, không tắt sớm (HOLD_ON). |
| P4-03a | A. Debounce OFF (ON -> OFF) | T+40s (2026-12-17T09:00:40Z) | 1.0 | 0.40 | FALSE | 0 | 1 | ON | 1.025 | ON | Mẫu ẩm 1/6 (VWC >= 0.38, dt=10s) -> k_off=1. |
| P4-03b | A. Debounce OFF (ON -> OFF) | T+50s (2026-12-17T09:00:50Z) | 1.0 | 0.40 | FALSE | 0 | 2 | ON | 1.020 | ON | Mẫu ẩm 2/6 liên tiếp -> k_off=2. |
| P4-03c | A. Debounce OFF (ON -> OFF) | T+60s (2026-12-17T09:01:00Z) | 1.0 | 0.40 | FALSE | 0 | 3 | ON | 1.017 | ON | Mẫu ẩm 3/6 liên tiếp -> k_off=3. |
| P4-03d | A. Debounce OFF (ON -> OFF) | T+70s (2026-12-17T09:01:10Z) | 1.0 | 0.40 | FALSE | 0 | 4 | ON | 1.014 | ON | Mẫu ẩm 4/6 liên tiếp -> k_off=4. |
| P4-03e | A. Debounce OFF (ON -> OFF) | T+80s (2026-12-17T09:01:20Z) | 1.0 | 0.40 | FALSE | 0 | 5 | ON | 1.013 | ON | Mẫu ẩm 5/6 liên tiếp -> k_off=5. |
| P4-03f | A. Debounce OFF (ON -> OFF) | T+90s (2026-12-17T09:01:30Z) | 1.0 | 0.40 | FALSE | 0 | 0 | OFF | 1.011 | OFF | Mẫu ẩm 6/6 liên tiếp (VWC >= 0.38) -> tắt van OFF và reset k_off=0 (DEBOUNCE_OFF). |
| P4-04a | A. Salinity Lockout (Đất phù sa) | T+100s (2026-12-17T09:01:40Z) | 3.2 | 0.25 | FALSE | 0 | 0 | OFF | 1.230 | OFF | [Đất phù sa - alluvial] ec_w=3.2 >= 3.0 -> SALINITY_LOCKOUT khóa van OFF ngay lập tức, k_on=0, k_off=0 (không chờ debounce). |
| P4-04b | A. Salinity Lockout (Đất phèn/sét nặng) | T+110s (2026-12-17T09:01:50Z) | 2.6 | 0.25 | FALSE | 0 | 0 | OFF | 1.355 | OFF | [Đất phèn/sét nặng - acid_sulfate_heavy_clay] ec_w=2.6 >= 2.5 -> SALINITY_LOCKOUT khóa van OFF ngay lập tức, k_on=0, k_off=0. |
| P4-04c | A. Rửa mặn (Rain Leaching) | T+120s..140s (2026-12-17T09:02:00Z..20Z) | 0.8 | 0.35 | TRUE | 0 | 0 | ON | > 1.500 | ON | Mưa ngọt (rain_flag=true, ec_w=0.8 <= 1.5) khi ec_e_72h > 1.5 và VWC=0.35 < 0.50 -> debounce 3 mẫu (k_on: 1 -> 2 -> 0) bật van rửa mặn (RAIN_LEACHING_ON). |
| P4-05a | B. Bản tin đến trễ (10-90s) | T+20s (2026-12-17T09:10:20Z) | 1.0 | 0.24 | FALSE | 2 | 0 | OFF | 1.000 | OFF | Van đang OFF, đã nhận 2 mẫu khô liên tiếp (k_on=2), last_event_time = 09:10:20Z. |
| P4-05b | B. Bản tin đến trễ (10-90s) | T-30s (2026-12-17T09:09:30Z) [đến sau 09:10:20Z] | 0.9 | 0.45 | FALSE | 2 | 0 | OFF | 1.000 | OFF | Bản tin cũ trễ 50s -> IGNORED_LATE_EVENT, bỏ qua cập nhật state, giữ nguyên k_on=2 và ec_e_72h. |
| P4-06a | B. Bản tin đến trễ (10-90s) | T+80s (2026-12-17T09:12:20Z) | 1.0 | 0.40 | FALSE | 0 | 4 | ON | 1.000 | ON | Van đang ON, đã nhận 4 mẫu ẩm liên tiếp (k_off=4), last_event_time = 09:12:20Z. |
| P4-06b | B. Bản tin đến trễ (10-90s) | T+10s (2026-12-17T09:11:10Z) [đến sau 09:12:20Z] | 1.0 | 0.20 | FALSE | 0 | 4 | ON | 1.000 | ON | Bản tin cũ trễ 70s (biên 60-90s) -> IGNORED_LATE_EVENT, không reset oan k_off (giữ nguyên k_off=4). |
| P4-07a | B. Bản tin đến trễ (10-90s) | T+20s (2026-12-17T09:15:20Z) [nhận thứ 1] | 1.0 | 0.24 | FALSE | 1 | 0 | OFF | 1.000 | OFF | Chuỗi đảo thứ tự: bản tin T+20s đến trước -> cập nhật last_event_time = 09:15:20Z, k_on=1. |
| P4-07b | B. Bản tin đến trễ (10-90s) | T+10s (2026-12-17T09:15:10Z) [nhận thứ 2] | 1.0 | 0.24 | FALSE | 1 | 0 | OFF | 1.000 | OFF | Bản tin T+10s lệch -10s so với last_event_time (09:15:20Z) -> IGNORED_LATE_EVENT, giữ nguyên state trong State Store. |
| P4-07c | B. Bản tin đến trễ (10-90s) | T+30s (2026-12-17T09:15:30Z) [nhận thứ 3] | 1.0 | 0.24 | FALSE | 2 | 0 | OFF | 1.000 | OFF | Bản tin T+30s hợp lệ theo event_time -> cập nhật last_event_time = 09:15:30Z, k_on=2. |
| P4-08a | C. Mảng vòng 72h & Nghỉ 96h | T+0s (2026-12-17T09:00:00Z) | 2.0 | 0.30 | FALSE | 0 | 0 | OFF | 2.000 | OFF | Khởi tạo state rỗng (total_dt=0) nên ec_e_72h = ec_w = 2.000 dS/m. |
| P4-08b | C. Mảng vòng 72h & Nghỉ 96h | T+2h (2026-12-17T11:00:00Z) | 1.0 | 0.30 | FALSE | 0 | 0 | OFF | 1.000 | OFF | Bước dt=2h được giới hạn cap dt_capped=60s (slot H2 ghi 1.0*60s), trung bình có trọng số với slot cũ. |
| P4-08c | C. Mảng vòng 72h & Nghỉ 96h | T+2h+30s (2026-12-17T11:00:30Z) | 1.0 | 0.30 | FALSE | 0 | 0 | OFF | 1.000 | OFF | Cộng dồn dt=30s (<=60s) vào slot H2, không vượt giới hạn 60s/event. |
| P4-09a | C. Mảng vòng 72h & Nghỉ 96h | H0 (2026-12-17T09:00:00Z) | 3.5 | 0.30 | FALSE | 0 | 0 | OFF | 3.500 | OFF | Slot giờ H0 lưu độ mặn ec_w=3.5 dS/m (SALINITY_LOCKOUT do ec_w >= 3.0). |
| P4-09b | C. Mảng vòng 72h & Nghỉ 96h | H0+10h (2026-12-17T19:00:00Z) | 2.0 | 0.30 | FALSE | 0 | 0 | OFF | 2.750 | OFF | Bước trung gian H0+10h (trong cửa sổ 72h): thêm slot H10 (ec_w=2.0, dt_capped=60s) -> trung bình có trọng số (3.5*60 + 2.0*60)/120 = 2.750 dS/m. |
| P4-09c | C. Mảng vòng 72h & Nghỉ 96h | H0+73h (2026-12-20T10:00:00Z) | 1.0 | 0.30 | FALSE | 0 | 0 | OFF | 1.500 | OFF | Tại H0+73h, slot H0 quá 72h bị trượt ra; giữ slot H10 (2.0*60) + slot mới (1.0*60) -> ec_e_72h = (2.0*60 + 1.0*60)/120 = 1.500 dS/m. |
| P4-10a | C. Mảng vòng 72h & Nghỉ 96h | H0 (2026-12-17T09:00:00Z) | 3.5 | 0.30 | FALSE | 0 | 0 | OFF | 3.500 | OFF | Trạm đang khóa SALINITY_LOCKOUT với ec_e_72h = 3.500 dS/m. |
| P4-10b | C. Mảng vòng 72h & Nghỉ 96h | H0+96h (2026-12-21T09:00:00Z) | 1.2 | 0.24 | FALSE | 1 | 0 | OFF | 1.200 | OFF | Mất tín hiệu liên tục 96h (> 72h) -> xóa sạch toàn bộ 72 slot cũ nên ec_e_72h = ec_w mới = 1.200 dS/m; VWC=0.24 < 0.28 nên k_on=1. |
| P4-11 | D. Fail-safe > 60s -> OFF | T+0s (2026-12-17T09:20:00Z) [truy vấn lúc 09:20:55Z] | 1.0 | 0.25 | FALSE | 0 | 0 | ON | 1.000 | ON | Trạm đang tưới ON, bản tin cuối cách hiện tại 55s (<= 60s) -> valve_command giữ ON (is_failsafe_expired=false). |
| P4-12 | D. Fail-safe > 60s -> OFF | T+0s (2026-12-17T09:20:00Z) [truy vấn lúc 09:21:05Z] | 1.0 | 0.25 | FALSE | 0 | 0 | ON | 1.000 | OFF | Trạm đang tưới ON (raw), mất kết nối 65s (> 60s) -> view PostgreSQL tự ép valve_command = OFF (is_failsafe_expired=true). |
| P4-13 | A. Salinity Lockout (Có mưa) | T+0s (2026-12-17T09:30:00Z) | 3.4 | 0.30 | TRUE | 0 | 0 | OFF | 3.400 | OFF | Có mưa (rain_flag=true) nhưng EC_w=3.4 >= 3.0 -> kích hoạt SALINITY_LOCKOUT ngay lập tức, khóa van OFF, k_on=0, k_off=0. |
