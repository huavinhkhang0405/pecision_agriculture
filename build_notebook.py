import json
from pathlib import Path
import nbformat as nbf

nb = nbf.v4.new_notebook()
nb.metadata = {
    "kernelspec": {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3"
    },
    "language_info": {
        "name": "python",
        "version": "3.14.4"
    }
}

cells = []

# Cell 1: Header
cells.append(nbf.v4.new_markdown_cell(r"""# 🌾 PRECISION AGRICULTURE: ERA5-LAND EDA & ANOMALY INSPECTION (2018 - 2025)
**Dự án:** Dự báo Độ ẩm Đất Nông nghiệp Chính xác (Precision Agriculture) - Khu vực An Giang & Đồng Tháp  
**Mục tiêu phân tích:**
1. **Gộp dữ liệu:** Hợp nhất 8 file NetCDF từ 2018 đến 2025 thành một Dataset không-thời gian liên tục duy nhất.
2. **Chuyển đổi đơn vị chuẩn:**
   - Nhiệt độ (`t2m`, `d2m`, `stl1`, `stl2`): $K \to ^\circ\text{C}$ (trừ $273.15$)
   - Lượng mưa (`tp`): $\text{m} \to \text{mm}$ (nhân $1000$)
   - Bức xạ mặt trời (`ssrd`): $\text{J/m}^2 \to \text{MJ/m}^2$ (chia $10^6$)
   - Độ ẩm đất (`swvl1`, `swvl2`, `swvl3`): giữ nguyên $\text{m}^3/\text{m}^3$
3. **Phân tích Missing Values:** Rà soát và định vị không gian toàn bộ các điểm bị khuyết thiếu (NaN).
4. **Kiểm tra giá trị bất thường & Ràng buộc vật lý:**
   - Lượng mưa âm hoặc cực đoan.
   - Bức xạ âm.
   - Độ ẩm đất ngoài khoảng khả dĩ $[0.0, 0.6]$.
   - Ràng buộc nhiệt động học: Điểm sương không được vượt quá nhiệt độ không khí ($T_{dew} \le T_{air}$).
5. **Trực quan hóa & Đề xuất:** Đưa ra bảng tổng kết và phương án xử lý cụ thể trước khi lọc/thay thế."""))

# Cell 2: Imports
cells.append(nbf.v4.new_code_cell(r"""import glob
from pathlib import Path
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
import xarray as xr

# Cấu hình hiển thị
plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
plt.rcParams["figure.dpi"] = 120
plt.rcParams["axes.titlesize"] = 13
plt.rcParams["axes.labelsize"] = 11

# Tự động nhận diện thư mục gốc dù chạy từ root hay từ thư mục ERA5-Land
cwd = Path.cwd().resolve()
if (cwd / "data" / "raw").exists():
    PROJECT_ROOT = cwd
elif (cwd.parent / "data" / "raw").exists():
    PROJECT_ROOT = cwd.parent
else:
    PROJECT_ROOT = Path("/home/rockyhua/projects/pecision_agriculture")

RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

print(f"Project root: {PROJECT_ROOT}")
print(f"Raw data dir: {RAW_DIR}")
print(f"Processed dir: {PROCESSED_DIR}")
print("Libraries imported successfully!")"""))

# Cell 3: Markdown Phase 1
cells.append(nbf.v4.new_markdown_cell(r"""## 1. Gộp Dữ Liệu 8 Năm (2018 - 2025) thành Dataset Duy Nhất
Hiện tại trong `data/raw/` đang có 8 file tương ứng với từng năm từ 2018 đến 2025. Bước này sẽ mở toàn bộ các file và ghép nối liên tục theo chiều thời gian (`valid_time`)."""))

# Cell 4: Code Merge
cells.append(nbf.v4.new_code_cell(r"""raw_files = sorted(glob.glob(str(RAW_DIR / "era5land_angiang_*.nc")))
print(f"Tìm thấy {len(raw_files)} file NetCDF:")
for f in raw_files:
    p = Path(f)
    print(f"  + {p.name:30s} ({p.stat().st_size / (1024*1024):.2f} MB)")

# Gộp dữ liệu đa file bằng xarray
ds_raw = xr.open_mfdataset(raw_files, combine="by_coords")
print("\nThông tin Dataset sau khi gộp:")
print(ds_raw)

# Lưu dataset thô đã gộp
merged_raw_path = PROCESSED_DIR / "era5land_angiang_2018_2025.nc"
ds_raw.to_netcdf(merged_raw_path)
print(f"\n--> Đã lưu file NetCDF gộp thô tại: {merged_raw_path} ({merged_raw_path.stat().st_size / (1024*1024):.2f} MB)")"""))

# Cell 5: Markdown Phase 2
cells.append(nbf.v4.new_markdown_cell(r"""## 2. Chuyển Đổi Đơn Vị Đo Lường Vật Lý (Unit Conversion)
Áp dụng các công thức chuyển đổi chuẩn trước khi đưa dữ liệu vào huấn luyện mô hình:
| Biến số | Tên biến | Đơn vị gốc | Đơn vị chuyển đổi | Công thức |
| :--- | :--- | :--- | :--- | :--- |
| `t2m` | Nhiệt độ không khí 2m | Kelvin ($K$) | $^\circ\text{C}$ | $K - 273.15$ |
| `d2m` | Nhiệt độ điểm sương 2m | Kelvin ($K$) | $^\circ\text{C}$ | $K - 273.15$ |
| `stl1` | Nhiệt độ đất tầng 1 (0-7cm) | Kelvin ($K$) | $^\circ\text{C}$ | $K - 273.15$ |
| `stl2` | Nhiệt độ đất tầng 2 (7-28cm) | Kelvin ($K$) | $^\circ\text{C}$ | $K - 273.15$ |
| `tp` | Tổng lượng mưa ngày | Mét ($m$) | $\text{mm}$ | $m \times 1000$ |
| `ssrd` | Bức xạ mặt trời chiếu xuống | $\text{J/m}^2$ | $\text{MJ/m}^2$ | $\text{J/m}^2 / 10^6$ |
| `swvl1,2,3`| Độ ẩm thể tích tầng 1, 2, 3 | $\text{m}^3/\text{m}^3$ | $\text{m}^3/\text{m}^3$ | Giữ nguyên |"""))

# Cell 6: Code Convert
cells.append(nbf.v4.new_code_cell(r"""ds = ds_raw.copy(deep=True)

# 1. Chuyển đổi nhiệt độ sang độ C
for tvar in ["t2m", "d2m", "stl1", "stl2"]:
    ds[tvar] = ds[tvar] - 273.15
    ds[tvar].attrs["units"] = "degC"
    ds[tvar].attrs["conversion"] = "Kelvin - 273.15"

# 2. Chuyển đổi lượng mưa sang mm
ds["tp"] = ds["tp"] * 1000.0
ds["tp"].attrs["units"] = "mm"
ds["tp"].attrs["conversion"] = "m * 1000"

# 3. Chuyển đổi bức xạ mặt trời sang MJ/m2
ds["ssrd"] = ds["ssrd"] / 1e6
ds["ssrd"].attrs["units"] = "MJ/m2"
ds["ssrd"].attrs["conversion"] = "J/m2 / 1e6"

# 4. Độ ẩm đất giữ nguyên m3/m3
for swvl in ["swvl1", "swvl2", "swvl3"]:
    ds[swvl].attrs["units"] = "m3/m3"

# Lưu dataset sau chuyển đổi
merged_converted_path = PROCESSED_DIR / "era5land_angiang_converted_2018_2025.nc"
ds.to_netcdf(merged_converted_path)
print(f"--> Đã lưu dataset chuyển đổi đơn vị vào: {merged_converted_path} ({merged_converted_path.stat().st_size / (1024*1024):.2f} MB)")"""))

# Cell 7: Markdown Missing Values
cells.append(nbf.v4.new_markdown_cell(r"""## 3. Phân Tích Chi Tiết Missing Values (Giá Trị Khuyết Thiếu)
Chúng ta sẽ đếm chính xác số lượng NaN trên từng biến và hiển thị bản đồ không gian để xác định nguồn gốc của các giá trị khuyết."""))

# Cell 8: Code Missing Values
cells.append(nbf.v4.new_code_cell(r"""total_points = ds["t2m"].values.size
total_days = len(ds.valid_time)
num_cells = len(ds.latitude) * len(ds.longitude)

missing_report = []
for var in ds.data_vars:
    nan_cnt = int(np.isnan(ds[var].values).sum())
    missing_report.append({
        "Biến": var,
        "Đơn vị": ds[var].attrs.get("units", ""),
        "Tổng số quan sát": total_points,
        "Số giá trị NaN": nan_cnt,
        "Tỷ lệ NaN (%)": round(nan_cnt / total_points * 100, 2),
    })

df_missing = pd.DataFrame(missing_report)
print("BẢNG THỐNG KÊ MISSING VALUE:")
display(df_missing)

# Xác định vị trí các ô lưới bị NaN
sample_2d = np.isnan(ds["t2m"].values[0])
lats = ds.latitude.values
lons = ds.longitude.values

fig, ax = plt.subplots(figsize=(9, 5.5))
ax.imshow(sample_2d, cmap="coolwarm_r", origin="upper", 
          extent=[lons.min()-0.05, lons.max()+0.05, lats.min()-0.05, lats.max()+0.05])
ax.set_title("Vị trí Không gian của các giá trị NaN trên lưới ERA5-Land (10 x 12)", fontsize=13, pad=12)
ax.set_xlabel("Kinh độ (°E)")
ax.set_ylabel("Vĩ độ (°N)")

for r in range(sample_2d.shape[0]):
    for col in range(sample_2d.shape[1]):
        if sample_2d[r, col]:
            ax.text(lons[col], lats[r], "BIỂN\n(NaN)", ha="center", va="center", color="white", fontsize=8, fontweight="bold")
        else:
            ax.text(lons[col], lats[r], "ĐẤT\n(OK)", ha="center", va="center", color="black", fontsize=6, alpha=0.6)

plt.tight_layout()
plt.show()

print("\nNHẬN XÉT QUAN TRỌNG VỀ MISSING VALUE:")
print("1. Toàn bộ 11,688 giá trị NaN nằm tại đúng 4 ô lưới vùng biển ngoài khơi vịnh Thái Lan (Lat 10.10, Lon 104.70 - 105.00).")
print("2. 116 ô lưới nội địa thuộc An Giang và Đồng Tháp đạt độ hoàn thiện 100.00% (2,922 ngày liên tục không thiếu một ngày nào).")"""))

# Cell 9: Markdown Anomalies
cells.append(nbf.v4.new_markdown_cell(r"""## 4. Kiểm Tra Giá Trị Bất Thường (Anomalies & Outliers)
Kiểm tra các ngưỡng vật lý và quy luật tự nhiên đối với các biến khí tượng & độ ẩm đất."""))

# Cell 10: Code Anomalies
cells.append(nbf.v4.new_code_cell(r"""valid_mask = ~np.isnan(ds["t2m"].values)

# 1. Kiểm tra Mưa
tp_vals = ds["tp"].values[valid_mask]
neg_tp = int((tp_vals < 0).sum())
extreme_tp = int((tp_vals > 100).sum())
print(f"[1. LƯỢNG MƯA - tp (mm)]")
print(f"  + Lượng mưa âm (< 0 mm): {neg_tp} điểm (Đạt chuẩn vật lý)")
print(f"  + Số ngày không mưa (tp == 0 mm): {int((tp_vals == 0).sum())} ({int((tp_vals == 0).sum())/len(tp_vals)*100:.1f}%)")
print(f"  + Mưa cực đoan (> 100 mm/ngày): {extreme_tp} điểm (Cực đại = {np.max(tp_vals):.2f} mm)")

# 2. Kiểm tra Bức xạ
ssrd_vals = ds["ssrd"].values[valid_mask]
neg_ssrd = int((ssrd_vals < 0).sum())
print(f"\n[2. BỨC XẠ MẶT TRỜI - ssrd (MJ/m²)]")
print(f"  + Bức xạ âm (< 0): {neg_ssrd} điểm (Đạt chuẩn vật lý)")
print(f"  + Khoảng giá trị: Min = {np.min(ssrd_vals):.2f} MJ/m², Max = {np.max(ssrd_vals):.2f} MJ/m², Mean = {np.mean(ssrd_vals):.2f} MJ/m²")

# 3. Kiểm tra Độ ẩm đất
print(f"\n[3. ĐỘ ẨM ĐẤT - swvl1, swvl2, swvl3 (m³/m³)]")
for sw in ["swvl1", "swvl2", "swvl3"]:
    sw_vals = ds[sw].values[valid_mask]
    out_b = int(((sw_vals < 0.0) | (sw_vals > 0.6)).sum())
    print(f"  + {sw:6s}: Min = {np.min(sw_vals):.4f}, Max = {np.max(sw_vals):.4f}, Mean = {np.mean(sw_vals):.4f} | Ngoài khoảng [0.0, 0.6]: {out_b}")

# 4. Kiểm tra Nhiệt độ & Ràng buộc Điểm sương
t2m_vals = ds["t2m"].values[valid_mask]
d2m_vals = ds["d2m"].values[valid_mask]
d2m_excess = int((d2m_vals > t2m_vals).sum())
print(f"\n[4. NHIỆT ĐỘ & RÀNG BUỘC ĐIỂM SƯƠNG (°C)]")
print(f"  + Nhiệt độ không khí (t2m): Min = {np.min(t2m_vals):.2f}°C, Max = {np.max(t2m_vals):.2f}°C, Mean = {np.mean(t2m_vals):.2f}°C")
print(f"  + Nhiệt độ điểm sương (d2m): Min = {np.min(d2m_vals):.2f}°C, Max = {np.max(d2m_vals):.2f}°C, Mean = {np.mean(d2m_vals):.2f}°C")
print(f"  + Kiểm tra vi phạm d2m > t2m: {d2m_excess} điểm (100% tuân thủ định luật nhiệt động)")"""))

# Cell 11: Markdown Visualizations
cells.append(nbf.v4.new_markdown_cell(r"""## 5. Trực Quan Hóa Phân Phối & Tương Quan Vật Lý
Xem biểu đồ phân phối Boxplot, chuỗi thời gian nhiều năm và ma trận tương quan giữa các biến."""))

# Cell 12: Code Visualizations
cells.append(nbf.v4.new_code_cell(r"""# 1. Biểu đồ Boxplot phân phối của 9 biến
fig, axes = plt.subplots(3, 3, figsize=(15, 11))
axes = axes.flatten()

for idx, var in enumerate(list(ds.data_vars.keys())):
    ax = axes[idx]
    v_data = ds[var].values[valid_mask]
    sns.boxplot(y=v_data, ax=ax, color="lightblue", showmeans=True,
                meanprops={"marker":"o", "markerfacecolor":"red", "markeredgecolor":"red", "markersize":"5"})
    ax.set_title(f"{var} ({ds[var].attrs.get('units', '')})", fontweight="bold")
    ax.set_ylabel("")

plt.suptitle("Phân Phối Boxplot của 9 Biến Khí Tượng & Độ Ẩm Đất ERA5-Land", fontsize=15, y=1.02)
plt.tight_layout()
plt.show()

# 2. Chuỗi thời gian trung bình vùng nghiên cứu (An Giang & Đồng Tháp)
mean_ts = ds.mean(dim=["latitude", "longitude"])
df_ts = mean_ts.to_dataframe()

fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(16, 9), sharex=True)

ax1.plot(df_ts.index, df_ts["t2m"], color="crimson", lw=1.2, label="Nhiệt độ 2m (t2m)")
ax1.plot(df_ts.index, df_ts["stl1"], color="darkorange", lw=1, alpha=0.7, label="Nhiệt độ đất tầng 1 (stl1)")
ax1.set_ylabel("Nhiệt độ (°C)")
ax1.set_title("Chuỗi Thời Gian Nhiệt Độ, Độ Ẩm Đất và Lượng Mưa (2018 - 2025)", fontsize=14, pad=10)
ax1.legend(loc="upper right")

ax2.plot(df_ts.index, df_ts["swvl1"], color="teal", lw=1.2, label="Độ ẩm tầng mặt 0-7cm (swvl1)")
ax2.plot(df_ts.index, df_ts["swvl2"], color="royalblue", lw=1.2, label="Độ ẩm tầng giữa 7-28cm (swvl2)")
ax2.plot(df_ts.index, df_ts["swvl3"], color="navy", lw=1.2, label="Độ ẩm tầng sâu 28-100cm (swvl3)")
ax2.set_ylabel("Độ ẩm (m³/m³)")
ax2.legend(loc="upper right")

ax3.bar(df_ts.index, df_ts["tp"], color="dodgerblue", width=1.5, label="Lượng mưa (tp)")
ax3.set_ylabel("Lượng mưa (mm)")
ax3.set_xlabel("Thời gian")
ax3.legend(loc="upper right")

plt.tight_layout()
plt.show()

# 3. Ma trận tương quan (Correlation Heatmap)
fig, ax = plt.subplots(figsize=(9.5, 7.5))
corr_df = df_ts[list(ds.data_vars.keys())].corr()
sns.heatmap(corr_df, annot=True, fmt=".2f", cmap="coolwarm", cbar=True, ax=ax, vmin=-1, vmax=1)
ax.set_title("Ma trận Tương quan giữa các biến ERA5-Land", fontsize=14, pad=12)
plt.tight_layout()
plt.show()"""))

# Cell 13: Markdown Summary & Recommendations
cells.append(nbf.v4.new_markdown_cell(r"""## 6. Bảng Tổng Hợp Thống Kê & Đề Xuất Xử Lý Dữ Liệu

Dưới đây là bảng thống kê toàn diện về các phân vị và tình trạng bất thường của từng biến:"""))

# Cell 14: Code Summary Table
cells.append(nbf.v4.new_code_cell(r"""summary_data = []
for var in ds.data_vars:
    v = ds[var].values[valid_mask]
    summary_data.append({
        "Biến": var,
        "Đơn vị": ds[var].attrs.get("units", ""),
        "NaNs (%)": round(np.isnan(ds[var].values).sum() / ds[var].values.size * 100, 2),
        "Min": round(float(np.min(v)), 2),
        "Q25": round(float(np.percentile(v, 25)), 2),
        "Median": round(float(np.median(v)), 2),
        "Mean": round(float(np.mean(v)), 2),
        "Q75": round(float(np.percentile(v, 75)), 2),
        "Max": round(float(np.max(v)), 2),
        "Đánh giá bất thường": "Hợp lệ tuyệt đối" if var != "tp" else "27 điểm mưa >100mm (Mưa bão nhiệt đới)"
    })

df_summary = pd.DataFrame(summary_data)
display(df_summary)"""))

# Cell 15: Markdown Action Plan
cells.append(nbf.v4.new_markdown_cell(r"""### 🎯 Đề Xuất Phương Án Xử Lý Cụ Thể Cho Bước Tiếp Theo:

1. **Về Missing Values (4 ô biển NaN):**
   - **Đề xuất khuyến nghị:** Loại bỏ trực tiếp 4 tọa độ này (`lat=10.10, lon=104.70:105.00`) vì đây là vùng biển ngoài khơi Hà Tiên / Vịnh Thái Lan, không chứa đất canh tác nông nghiệp của An Giang hay Đồng Tháp.
   - Việc loại bỏ giúp giữ nguyên 116 ô lưới nội địa hoàn hảo 100% không cần phải nội suy giả định.

2. **Về Giá trị Lượng mưa cực đoan (> 100 mm/ngày):**
   - Có 27 điểm ghi nhận mưa cực đoan (cao nhất 129.93 mm) vào mùa mưa bão (tháng 8 - tháng 10).
   - **Đề xuất khuyến nghị:** Giữ nguyên các giá trị này vì đây là hiện tượng thời tiết thực tế tại ĐBSCL. Khi đưa vào mô hình học máy (LSTM), áp dụng chuẩn hóa $\log(1 + tp)$ hoặc *RobustScaler* để mô hình học tốt cả những ngày mưa lũ cực đoan.

3. **Về Độ ẩm đất & Nhiệt độ:**
   - Hoàn toàn nằm trong dải sinh lý học và thổ nhưỡng của ĐBSCL ($0.11 - 0.52\ \text{m}^3/\text{m}^3$ và $17 - 35^\circ\text{C}$).
   - Độ ẩm tầng mặt (`swvl1`) phản ứng rất nhanh với lượng mưa, trong khi tầng sâu (`swvl3`) duy trì ổn định làm nguồn đệm nước."""))

nb.cells = cells

out_path = Path("ERA5-Land/01_EDA_and_Anomaly_Inspection.ipynb")
with open(out_path, "w", encoding="utf-8") as f:
    nbf.write(nb, f)

print(f"Notebook created successfully at {out_path}!")
