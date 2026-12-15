# Chi tiết file dữ liệu raw ERA5-Land (`era5land_angiang_2018.nc`)

## 1. Thông tin chung & Metadata

- **Đường dẫn file:** `data/raw/era5land_angiang_2018.nc` (thuộc chuỗi dữ liệu raw 8 năm `2018–2025` trong `data/raw/`, tương đương `data/raw/era5land_angiang_2018/data_0.nc` giải nén từ `era5land_angiang_2018.zip`)
- **Định dạng:** `NETCDF4`
- **Chuẩn quy ước (`Conventions`):** `CF-1.7`
- **Dung lượng:** `889,958 bytes` (~`870 KB` trên đĩa, ~`2 MB` khi mở trong RAM)
- **Nguồn / Cơ quan cung cấp (`institution`):** `European Centre for Medium-Range Weather Forecasts` (`GRIB_centre: ecmf`, `GRIB_subCentre: 0`)
- **Lịch sử chuyển đổi (`history`):** `2026-09-11T05:56 GRIB to CDM+CF via cfgrib-0.9.15.1/ecCodes-2.48.0` (từ `data.grib`)

---

## 2. Chiều dữ liệu (Dimensions) & Tọa độ (Coordinates)

- **Hình dạng mỗi biến (`shape`):** `(365, 10, 12)` (`float32`), tương ứng `43,800` giá trị/biến.
- **Lưới không gian:** `10 × 12 = 120` ô lưới (độ phân giải `0.1° × 0.1°`, ~9–11 km, khu vực An Giang – Đồng Tháp và lân cận).

| Tọa độ | Kích thước | Kiểu dữ liệu | Phạm vi / Giá trị |
| --- | --- | --- | --- |
| `valid_time` | `365` | `datetime64[ns]` | `2018-01-01` → `2018-12-31` (tần suất theo ngày) |
| `latitude` | `10` | `float64` | `[11.0, 10.9, 10.8, 10.7, 10.6, 10.5, 10.4, 10.3, 10.2, 10.1]` (`degrees_north`, giảm dần) |
| `longitude` | `12` | `float64` | `[104.7, 104.8, 104.9, 105.0, 105.1, 105.2, 105.3, 105.4, 105.5, 105.6, 105.7, 105.8]` (`degrees_east`, tăng dần) |
| `number` | scalar | `int64` | `0` (ensemble member numerical id) |
| `expver` | `365` | `<U4` | `'0001'` (phiên bản ERA5) |

---

## 3. Chi tiết 9 biến dữ liệu (Data Variables)

| Biến | Tên đầy đủ (`long_name`) | Tầng / Độ sâu (`GRIB_depthBelowLandLayer`) | Đơn vị raw (`units`) | Loại bước (`GRIB_stepType`) | Min | Max | Mean | Std |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `t2m` | 2 metre temperature | surface (`2m`) | `K` | `instant` | `290.2616` | `301.8763` | `298.2377` | `1.4133` |
| `d2m` | 2 metre dewpoint temperature | surface (`2m`) | `K` | `instant` | `287.0991` | `299.2511` | `296.5553` | `1.5508` |
| `stl1` | Soil temperature level 1 | `0–7 cm` (`depth=0.0`) | `K` | `instant` | `292.8739` | `303.3973` | `299.3620` | `1.3483` |
| `stl2` | Soil temperature level 2 | `7–28 cm` (`depth=7.0`) | `K` | `instant` | `296.5249` | `305.8052` | `300.9312` | `1.3179` |
| `swvl1` | Volumetric soil water layer 1 | `0–7 cm` (`depth=0.0`) | `m³ m⁻³` | `instant` | `0.1236` | `0.5200` | `0.3714` | `0.0892` |
| `swvl2` | Volumetric soil water layer 2 | `7–28 cm` (`depth=7.0`) | `m³ m⁻³` | `instant` | `0.1355` | `0.5200` | `0.3641` | `0.0930` |
| `swvl3` | Volumetric soil water layer 3 | `28–100 cm` (`depth=28.0`) | `m³ m⁻³` | `instant` | `0.1768` | `0.5200` | `0.3609` | `0.0809` |
| `ssrd` | Surface short-wave (solar) radiation downwards | surface | `J m⁻²` | `accum` | `1,743,176.0000` | `25,355,194.0000` | `17,649,514.0000` | `4,167,248.0000` |
| `tp` | Total precipitation | surface | `m` | `accum` | `0.0000` | `0.1299` | `0.0055` | `0.0077` |

**Ghi chú quy đổi đơn vị phổ biến:**
- Nhiệt độ (`t2m`, `d2m`, `stl1`, `stl2`): `K − 273.15 → °C`
- Lượng mưa (`tp`): `m × 1000 → mm`
- Bức xạ mặt trời (`ssrd`): `J m⁻² / 10⁶ → MJ m⁻²`

---

## 4. Phân tích dữ liệu khuyết (`NaN`)

- **Tỷ lệ `NaN` trên mỗi biến:** `1,460 / 43,800` giá trị (`3.33%`), còn lại `42,340` giá trị hợp lệ (`96.67%`).
- **Phân bố không gian:** Toàn bộ `NaN` nằm cố định ở **4 ô lưới góc tây nam** (thiếu `365/365` ngày do land-sea mask của ERA5-Land trên vùng biển/mặt nước):
  - `(lat=10.1, lon=104.7)`
  - `(lat=10.1, lon=104.8)`
  - `(lat=10.1, lon=104.9)`
  - `(lat=10.1, lon=105.0)`
- **Các ô đất liền còn lại:** `116` ô lưới còn lại có đầy đủ `100%` dữ liệu cho cả năm `2018`.

---

## 5. Mẫu 5 bản ghi đầu tiên (`lat = 11.0`, `lon = 104.7`)

| `valid_time` | `t2m` (`K`) | `d2m` (`K`) | `stl1` (`K`) | `stl2` (`K`) | `swvl1` (`m³ m⁻³`) | `swvl2` (`m³ m⁻³`) | `swvl3` (`m³ m⁻³`) | `ssrd` (`J m⁻²`) | `tp` (`m`) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `2018-01-01` | `294.883392` | `290.149780` | `296.497681` | `299.030487` | `0.392426` | `0.405609` | `0.385162` | `19537612.0` | `0.000000e+00` |
| `2018-01-02` | `294.900360` | `289.676270` | `296.222870` | `298.657043` | `0.377655` | `0.397003` | `0.383774` | `20304856.0` | `4.261732e-07` |
| `2018-01-03` | `295.383209` | `291.651978` | `296.218170` | `298.516571` | `0.364929` | `0.388733` | `0.382309` | `20185412.0` | `8.523463e-07` |
| `2018-01-04` | `295.586914` | `293.814453` | `296.731415` | `298.783264` | `0.356445` | `0.382339` | `0.381119` | `15493796.0` | `1.662969e-06` |
| `2018-01-05` | `297.397430` | `295.757080` | `297.780945` | `299.460693` | `0.346100` | `0.375198` | `0.379669` | `18147432.0` | `1.841783e-06` |
