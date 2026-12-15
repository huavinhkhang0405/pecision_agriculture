"""
Module trích xuất dữ liệu từ Canonical NetCDF (116 land cells x 2922 days)
thành bảng cấu trúc thời gian - không gian có gán cell_id và tọa độ.
"""

import sys
from pathlib import Path
import numpy as np
import pandas as pd
import xarray as xr
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def load_config(config_path: Path = None) -> dict:
    if config_path is None:
        config_path = PROJECT_ROOT / "configs" / "config.yaml"
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def extract_tabular_dataset(nc_path: Path) -> pd.DataFrame:
    """
    Đọc canonical NetCDF, lọc 116 ô đất liền theo land_mask,
    trích xuất thành DataFrame chuỗi thời gian phân cấp (cell_id, time).
    """
    print(f"--> Đang nạp tập dữ liệu NetCDF chuẩn hóa từ: {nc_path}")
    ds = xr.open_dataset(nc_path)

    if "land_mask" not in ds:
        raise ValueError("Dataset không chứa DataArray 'land_mask'!")

    land_mask = ds["land_mask"].values  # (10, 12) bool
    lats = ds.latitude.values
    lons = ds.longitude.values
    times = pd.to_datetime(ds.valid_time.values)

    # Tìm danh sách tọa độ 116 ô đất liền
    land_coords = []
    cell_id = 0
    for r in range(len(lats)):
        for c in range(len(lons)):
            if land_mask[r, c]:
                land_coords.append({
                    "cell_id": cell_id,
                    "grid_r": r,
                    "grid_c": c,
                    "latitude": float(lats[r]),
                    "longitude": float(lons[c]),
                })
                cell_id += 1

    df_cells = pd.DataFrame(land_coords)
    num_cells = len(df_cells)
    num_times = len(times)
    print(f"    - Số ô đất liền hợp lệ: {num_cells}/120")
    print(f"    - Số mốc thời gian: {num_times} ngày (từ {times.min().date()} đến {times.max().date()})")
    print(f"    - Tổng số mẫu quan sát kỳ vọng: {num_cells * num_times:,}")

    # Trích xuất dữ liệu của từng biến
    variables = ["t2m", "d2m", "stl1", "stl2", "ssrd", "tp", "swvl1", "swvl2", "swvl3"]
    records = []

    # Duyệt theo từng ô để đảm bảo chuỗi thời gian liên tục và tăng tốc indexing
    for idx, row in df_cells.iterrows():
        c_id = int(row["cell_id"])
        r_idx = int(row["grid_r"])
        c_idx = int(row["grid_c"])
        lat_val = row["latitude"]
        lon_val = row["longitude"]

        sub_df = pd.DataFrame({
            "cell_id": c_id,
            "latitude": lat_val,
            "longitude": lon_val,
            "date": times,
        })

        for var in variables:
            # Lấy mảng 1D theo thời gian tại vị trí ô (r_idx, c_idx)
            sub_df[var] = ds[var].values[:, r_idx, c_idx]

        records.append(sub_df)

    df_all = pd.concat(records, ignore_index=True)
    df_all.sort_values(by=["cell_id", "date"], inplace=True)
    df_all.reset_index(drop=True, inplace=True)

    # Kiểm tra NaNs
    nan_count = df_all[variables].isna().sum().sum()
    assert nan_count == 0, f"Phát hiện {nan_count} NaNs trong 116 ô đất liền!"

    print(f"--> [HOÀN TẤT] Trích xuất thành công {len(df_all):,} dòng x {len(df_all.columns)} cột. 0 NaNs.")
    return df_all


def main():
    config = load_config()
    nc_path = PROJECT_ROOT / config["paths"]["canonical_nc"]
    output_dir = PROJECT_ROOT / config["paths"]["interim_dir"]
    output_dir.mkdir(parents=True, exist_ok=True)

    df = extract_tabular_dataset(nc_path)
    output_file = output_dir / "era5land_116cells_daily.parquet"
    print(f"--> Đang lưu dữ liệu interim bảng vào: {output_file}")
    df.to_parquet(output_file, index=False)
    print(f"    [Xong] Kích thước file: {output_file.stat().st_size / (1024*1024):.2f} MB")


if __name__ == "__main__":
    main()