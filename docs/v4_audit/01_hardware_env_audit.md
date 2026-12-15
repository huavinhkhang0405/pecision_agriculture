# Phase 1: Kiểm toán Hạ tầng Máy thật, WSL2 & Docker (V4.0 Lean Edition)

- **Ngày đo**: 2026-12-15 | **Chế độ**: Chỉ đọc (Read-only) | **Tham chiếu**: `reports/De_xuat_do_an_v4.docx`
- **Hệ điều hành Host**: Microsoft Windows 11 Home Single Language (10.0.26300 Build 26300)
- **WSL2**: WSL `2.5.10.0`, Kernel `6.6.87.2-1` | Default: `Ubuntu` (v2, `Running`); `docker-desktop` (v2, `Stopped`)

## 1. Bảng đối chiếu Thực tế vs. Ngưỡng V4.0 Lean Edition

| Hạng mục | Thực tế đo trực tiếp | Ngưỡng mục tiêu V4.0 | Đánh giá |
| --- | --- | --- | --- |
| **CPU Host / WSL2** | Intel Core i7-1165G7 (4C/8T); WSL2 gán `4 vCPU` (VT-x, HypervisorPresent=`True`) | Core i7-1165G7 (4C/8T), `processors=4` tránh tranh chấp | **ĐẠT** |
| **RAM Host** | Tổng `15.73 GB`; trống thực tế lúc đo `5.04 GB` (`vmmemWSL` ~`0.68 GB`, Docker chưa chạy) | 16 GB Host, đủ dư cho WSL2 `6 GB` + Windows | **VÀNG** |
| **WSL2 `.wslconfig`** | `C:\Users\DELL\.wslconfig`: `memory=4GB`, `processors=4`, `swap=8GB`, thiếu `sparseVhd=true` | `memory=6GB`, `processors=4`, `swap=1GB`, `sparseVhd=true` | **ĐỎ** |
| **RAM trong WSL2** | `3.8 GiB` tổng (`1.2 GiB` used, `2.6 GiB` avail), `Swap 8.0 GiB` | ≥ `6 GB` để gánh cụm Docker `~5.10 GB` | **ĐỎ** |
| **Ổ đĩa Host (`C:`)** | Duy nhất ổ `C:`: `455.9 GB` tổng, **trống `6.75 GB`** (`98.5%` đã dùng) | Tối thiểu `50–60 GB` trống (V4.0 dữ liệu/image `< 5.5 GB`) | **ĐỎ** |
| **Tệp `.vhdx` (WSL/Docker)** | Ubuntu `ext4.vhdx`: `28.89 GiB`; `docker_data.vhdx`: `16.72 GiB`; Docker `main/ext4.vhdx`: `123 MiB` (tất cả `NOT sparse`) | Bật `sparseVhd=true`, gọn dung lượng | **ĐỎ** |
| **Docker CLI & Engine** | Windows CLI `28.3.3` / Compose `v2.39.2-desktop.1`; Engine **ĐANG DỪNG** (`docker-desktop` Stopped, `AutoStart=false`), chưa bật WSL2 Integration | Docker Engine chạy ổn định & tích hợp WSL2 Ubuntu | **ĐỎ** |
| **Docker `info` (Server) / `system df`** | `KHÔNG XÁC MINH ĐƯỢC` (Engine dừng, pipe `dockerDesktopLinuxEngine` không tồn tại) | Cụm `~5.10 GB RAM`, đĩa dự án `< 5.5 GB` | **VÀNG** |
| **Image / Container / Volume** | `KHÔNG XÁC MINH ĐƯỢC` (Engine dừng; gián tiếp qua `docker_data.vhdx` = `16.72 GiB`, sửa lần cuối 26/11) | Dọn sạch tài nguyên cũ trước khi pull V4.0 | **VÀNG** |
| **Xung đột cổng cục bộ** | Cổng `5432` bị `postgresql-x64-17` (PID `7264`) chiếm trên `0.0.0.0:5432` & `[::]:5432`; 7 cổng còn lại (`2181, 3000, 7077, 8080, 8081, 9092, 9093`) trống | 8 cổng sạch hoặc ánh xạ lại cổng Host | **ĐỎ** |
| **Runtime (WSL2 Ubuntu)** | `python`/`python3`/`.venv`: `3.14.4`; `java`: OpenJDK `17.0.21.1`; `node`: `v22.16.0`; `git`: `2.53.0` | Python 3.x (ML/Sim), Java 17, Node, Git | **VÀNG** |

## 2. Danh sách Nút thắt

### Nút thắt ĐỎ (Chặn triển khai ngay)
1. **Cạn dung lượng ổ `C:` (`6.75 GB` trống / `98.5%` đầy)**: Thấp xa ngưỡng `50–60 GB`. Không đủ không gian an toàn để pull image V4.0 (~2.8–3.0 GB), lưu Shared Volume/Checkpoint (`< 5.5 GB`), mở rộng `.vhdx` và tránh lỗi ghi đĩa của Windows/Docker.
2. **Giới hạn RAM WSL2 quá thấp (`memory=4GB` → thực nhận `3.8 GiB`)**: Nhỏ hơn trần tài nguyên cụm Docker V4.0 (`~5.10 GB RAM`), chắc chắn gây OOMKilled hoặc swap thrashing nặng. Đồng thời thiếu `sparseVhd=true` và đặt `swap=8GB` quá lớn so với chuẩn V4.0 (`swap=1GB`).
3. **Docker Desktop đang dừng & chưa bật WSL2 Integration**: Lệnh `docker` không khả dụng trong Ubuntu WSL2 (`IntegratedWslDistros` trống trong `settings-store.json`), và chưa kiểm tra được danh sách image/volume bên trong `docker_data.vhdx` (`16.72 GiB`).
4. **Xung đột cổng `5432`**: Dịch vụ Windows `postgresql-x64-17` (PID `7264`) đang giữ cổng `5432`, sẽ làm container `postgres:16-alpine` của V4.0 thất bại nếu map `5432:5432`.

### Nút thắt VÀNG (Cần tối ưu trước khi chạy tải 50 msg/s)
1. **Áp lực RAM Host (`5.04 GB` trống / `15.73 GB` tổng)**: Nhiều dịch vụ DB nền trên Windows đang chạy (`MSSQLSERVER`, `MSSQL$SQLEXPRESS`: `193.1 MB`; `postgresql-x64-17`: `78.0 MB`; `MongoDB`: `41.9 MB`; `Redis`: `16.0 MB`) cùng `pagefile.sys` (`7.11 GB`) và tiến trình WSL nền (`agy`, `node`, `cgc`). Cần dừng bớt dịch vụ không dùng khi chạy benchmark V4.0 để tránh tràn RAM Host khi WSL2 tăng lên `6 GB`.
2. **Ba tệp `.vhdx` chưa bật sparse (`45.73 GiB` tổng)**: Ubuntu `ext4.vhdx` (`28.89 GiB`, trong đó `/home/rockyhua/.m2` = `2.2 GB`, `.cache` = `1.3 GB`) và `docker_data.vhdx` (`16.72 GiB`) không tự thu hồi dung lượng trống. Ngoài ra `C:\hiberfil.sys` đang chiếm `6.29 GB`.
3. **Phiên bản `Python 3.14.4` trên WSL2**: Rất mới; có thể gây lỗi tương thích wheel/C-extension khi cài `scikit-learn` / `pyarrow` / `pyspark` cục bộ (nên cân nhắc venv Python 3.11/3.12 nếu phát sinh lỗi build).
4. **Dữ liệu Docker nội bộ chưa xác minh**: `docker info` (Server), `docker system df`, images/containers/volumes đều đang ở trạng thái `KHÔNG XÁC MINH ĐƯỢC` cho tới khi khởi động Docker Desktop.

## 3. Lệnh dọn dẹp & cấu hình đề xuất (CHỈ ĐỀ XUẤT — CHƯA THỰC THI)

### 3.1. Cập nhật `C:\Users\DELL\.wslconfig` (PowerShell trên Windows)
```powershell
@"
[wsl2]
memory=6GB
processors=4
swap=1GB
sparseVhd=true
"@ | Set-Content -Path "$env:USERPROFILE\.wslconfig" -Encoding ascii
wsl --shutdown
```

### 3.2. Dọn dẹp Docker & kiểm tra dung lượng thật sau khi mở Docker Desktop
```powershell
# 1. Mở Docker Desktop -> Settings -> Resources -> WSL Integration -> bật "Ubuntu"
# 2. Kiểm tra và dọn tài nguyên Docker cũ (giải phóng phần lớn 16.72 GiB trong docker_data.vhdx)
docker system df -v
docker system prune -a --volumes
```

### 3.3. Giải phóng ổ `C:` về ngưỡng ≥ 50–60 GB & thu gọn VHDX (PowerShell Admin)
```powershell
# Tắt Hibernation nếu không dùng (giải phóng ngay ~6.29 GB từ hiberfil.sys)
powercfg /h off

# Bật sparse cho distro Ubuntu (sau khi wsl --shutdown) và nén VHDX Docker nếu cần
wsl --manage Ubuntu --set-sparse true
# Thu gọn thủ công docker_data.vhdx bằng Diskpart (chạy sau khi prune & thoát Docker Desktop):
# diskpart -> select vdisk file="C:\Users\DELL\AppData\Local\Docker\wsl\disk\docker_data.vhdx" -> compact vdisk -> exit

# Dọn bộ đệm Windows (Storage Sense / Disk Cleanup) & dọn cache trong WSL nếu cần (tuỳ chọn):
# (Trong WSL) rm -rf ~/.cache/pip ~/.cache/huggingface ~/.m2/repository
```

### 3.4. Xử lý xung đột cổng `5432` & dịch vụ DB nền (PowerShell Admin)
```powershell
# Tạm dừng PostgreSQL 17 và các DB nền không dùng trong phiên chạy V4.0 (hoặc đổi port Compose sang 5433:5432)
Stop-Service postgresql-x64-17, MSSQLSERVER, 'MSSQL$SQLEXPRESS', MongoDB, Redis
```

## 4. Kết luận Phase 1

- **Trạng thái**: **`BLOCKED_BY_DISK`** & **`BLOCKED_BY_WSL_CONFIG`**
- **Lý do chặn chính**: Ổ `C:` chỉ còn **`6.75 GB` trống** (ngưỡng yêu cầu `50–60 GB`), đồng thời `.wslconfig` đang giới hạn **`memory=4GB`** (không đủ cho cụm V4.0 `~5.10 GB` và chuẩn `6GB`) và thiếu **`sparseVhd=true`**. Ngoài ra cần bật Docker Desktop + WSL2 Integration và giải phóng cổng `5432` trước khi triển khai cụm ở các giai đoạn sau.
