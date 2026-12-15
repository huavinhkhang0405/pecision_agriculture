"""
Module Feature Engineering & Data Preparation cho Dự Báo Độ Ẩm Đất ĐBSCL.
- Tính toán bốc thoát hơi nước tham chiếu ET0 theo FAO-56 Penman-Monteith.
- Tính khoảng cách không gian Haversine tới sông Tiền và sông Hậu.
- Tạo các biến trễ thời gian (lags: 1, 2, 3, 7) và cửa sổ trượt (rolling: 3, 7 ngày).
- Xây dựng targets đa bước T+1, T+2, T+3 cho cả 3 tầng đất (swvl1, swvl2, swvl3).
- Phân chia tập dữ liệu chặt chẽ theo chuỗi thời gian (Train 2018-2022, Val 2023, Test 2024-2025).
- Chuẩn hóa đặc trưng (fit duy nhất trên Train) và lưu trữ thành các file parquet + metadata.
"""

import json
from pathlib import Path
import numpy as np
import pandas as pd
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def load_config(config_path: Path = None) -> dict:
    if config_path is None:
        config_path = PROJECT_ROOT / "configs" / "config.yaml"
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def calculate_fao56_et0(df: pd.DataFrame, default_u2: float = 1.8, albedo: float = 0.23) -> pd.Series:
    """
    Tính bốc thoát hơi nước tham chiếu ET0 (mm/ngày) theo chuẩn FAO-56 Penman-Monteith.
    Input:
      - t2m: nhiệt độ không khí 2m (°C)
      - d2m: nhiệt độ điểm sương 2m (°C)
      - ssrd: bức xạ mặt trời tích lũy ngày (MJ/m2/ngày)
      - default_u2: tốc độ gió chuẩn ở 2m (m/s)
    """
    t = df["t2m"].values
    t_dew = df["d2m"].values
    ssrd = df["ssrd"].values

    # Áp suất hơi bão hòa (es) và thực tế (ea) tính theo Tetens formula (kPa)
    es = 0.6108 * np.exp((17.27 * t) / (t + 237.3))
    ea = 0.6108 * np.exp((17.27 * t_dew) / (t_dew + 237.3))

    # Độ dốc đường cong áp suất hơi bão hòa delta (kPa/°C)
    delta = (4098.0 * es) / ((t + 237.3) ** 2)

    # Hằng số tâm lý ẩm gamma tại mực nước biển ĐBSCL (kPa/°C)
    gamma = 0.067

    # Bức xạ ròng sóng ngắn Rns (MJ/m2/ngày)
    r_ns = (1.0 - albedo) * ssrd
    # Bức xạ ròng ước lượng Rn (xấp xỉ 70% bức xạ sóng ngắn ròng sau khi trừ bức xạ sóng dài ròng Rnl)
    r_n = np.maximum(0.0, r_ns * 0.70)

    # Phương trình FAO-56 Penman-Monteith
    numerator = 0.408 * delta * r_n + gamma * (900.0 / (t + 273.15)) * default_u2 * (es - ea)
    denominator = delta + gamma * (1.0 + 0.34 * default_u2)
    et0 = numerator / denominator

    # Đảm bảo không âm
    return pd.Series(np.maximum(0.0, et0), index=df.index)


def haversine_distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Tính khoảng cách cung tròn Haversine (km) giữa 2 điểm tọa độ địa lý."""
    r = 6371.0  # Bán kính Trái Đất (km)
    phi1, phi2 = np.radians(lat1), np.radians(lat2)
    dphi = np.radians(lat2 - lat1)
    dlambda = np.radians(lon2 - lon1)
    a = np.sin(dphi / 2.0) ** 2 + np.cos(phi1) * np.cos(phi2) * np.sin(dlambda / 2.0) ** 2
    c = 2.0 * np.arctan2(np.sqrt(a), np.sqrt(1.0 - a))
    return r * c


def engineer_features(df_raw: pd.DataFrame, config: dict) -> tuple:
    """Tạo toàn bộ các đặc trưng không gian - thời gian, ET0, lags và targets đa bước."""
    print("--> Bắt đầu tạo đặc trưng thời gian - không gian (Feature Engineering)...")
    df = df_raw.copy()
    df["date"] = pd.to_datetime(df["date"])
    df.sort_values(by=["cell_id", "date"], inplace=True)
    df.reset_index(drop=True, inplace=True)

    # 1. Tính toán ET0
    et0_conf = config["features"].get("et0", {})
    u2 = et0_conf.get("default_wind_speed_m_s", 1.8)
    albedo = et0_conf.get("albedo", 0.23)
    df["et0"] = calculate_fao56_et0(df, default_u2=u2, albedo=albedo)
    print(f"    - Đã tính ET0 (FAO-56): Min={df['et0'].min():.2f}, Median={df['et0'].median():.2f}, Max={df['et0'].max():.2f} mm/ngày")

    # 2. Đặc trưng không gian tĩnh: Khoảng cách tới sông Tiền và sông Hậu
    tien_lat, tien_lon = config["spatial"]["rivers"]["tien_river"]
    hau_lat, hau_lon = config["spatial"]["rivers"]["hau_river"]

    # Tạo từ điển khoảng cách cho từng ô để tối ưu tốc độ
    unique_cells = df[["cell_id", "latitude", "longitude"]].drop_duplicates()
    cell_spatial_map = {}
    for _, r in unique_cells.iterrows():
        c_id = int(r["cell_id"])
        lat = float(r["latitude"])
        lon = float(r["longitude"])
        d_tien = haversine_distance_km(lat, lon, tien_lat, tien_lon)
        d_hau = haversine_distance_km(lat, lon, hau_lat, hau_lon)
        cell_spatial_map[c_id] = (d_tien, d_hau)

    df["dist_tien_km"] = df["cell_id"].map(lambda c: cell_spatial_map[c][0])
    df["dist_hau_km"] = df["cell_id"].map(lambda c: cell_spatial_map[c][1])

    # 3. Đặc trưng lịch mùa vụ nông nghiệp (Chu kỳ thời gian tuần hoàn)
    day_of_year = df["date"].dt.dayofyear
    df["doy_sin"] = np.sin(2.0 * np.pi * day_of_year / 365.25)
    df["doy_cos"] = np.cos(2.0 * np.pi * day_of_year / 365.25)
    df["month"] = df["date"].dt.month

    # 4. Tạo biến trễ (Lags) và Cửa sổ trượt (Rolling) theo từng ô cell_id
    lag_vars = ["t2m", "tp", "ssrd", "et0", "swvl1", "swvl2", "swvl3"]
    lag_days = config["features"]["lags"]["days"]  # [1, 2, 3, 7]

    feature_cols = [
        "dist_tien_km", "dist_hau_km", "doy_sin", "doy_cos", "month",
        "t2m", "d2m", "stl1", "stl2", "ssrd", "tp", "et0", "swvl1", "swvl2", "swvl3"
    ]
    new_cols = {}

    for var in lag_vars:
        for lag in lag_days:
            col_name = f"{var}_lag{lag}"
            new_cols[col_name] = df.groupby("cell_id")[var].shift(lag)
            feature_cols.append(col_name)

    # Rolling window (3 ngày và 7 ngày)
    for var in ["tp", "et0", "t2m"]:
        for win in [3, 7]:
            mean_col = f"{var}_roll_mean_{win}d"
            new_cols[mean_col] = df.groupby("cell_id")[var].transform(lambda s: s.shift(1).rolling(win).mean())
            feature_cols.append(mean_col)
            if var in ["tp", "et0"]:
                sum_col = f"{var}_roll_sum_{win}d"
                new_cols[sum_col] = df.groupby("cell_id")[var].transform(lambda s: s.shift(1).rolling(win).sum())
                feature_cols.append(sum_col)

    # Cân bằng nước khí quyển lũy kế 3 ngày và 7 ngày (P - ET0)
    new_cols["water_balance_3d"] = new_cols["tp_roll_sum_3d"] - new_cols["et0_roll_sum_3d"]
    new_cols["water_balance_7d"] = new_cols["tp_roll_sum_7d"] - new_cols["et0_roll_sum_7d"]
    feature_cols.extend(["water_balance_3d", "water_balance_7d"])

    # 5. Xây dựng Targets đa bước (T+1, T+2, T+3) cho cả 3 tầng đất
    target_vars = config["features"]["target_vars"]  # ['swvl1', 'swvl2', 'swvl3']
    target_cols = []
    for h in [1, 2, 3]:
        for var in target_vars:
            t_col = f"target_{var}_t{h}"
            new_cols[t_col] = df.groupby("cell_id")[var].shift(-h)
            target_cols.append(t_col)

    # Gộp toàn bộ cột mới vào DataFrame
    df_features = pd.concat([df, pd.DataFrame(new_cols, index=df.index)], axis=1)

    # Loại bỏ các dòng bị NaN ở rìa (7 ngày đầu do lag 7 và 3 ngày cuối do target T+3 của từng ô)
    df_clean = df_features.dropna().copy()
    df_clean.reset_index(drop=True, inplace=True)

    print(f"    - Số dòng trước khi dropna: {len(df_features):,}")
    print(f"    - Số dòng hợp lệ hoàn chỉnh: {len(df_clean):,}")
    print(f"    - Số đặc trưng dự báo: {len(feature_cols)} biến")
    print(f"    - Số biến mục tiêu (targets): {len(target_cols)} ({target_cols})")

    return df_clean, feature_cols, target_cols


def split_and_scale(df: pd.DataFrame, feature_cols: list, target_cols: list, config: dict):
    """
    Phân chia tập dữ liệu chặt chẽ theo thời gian:
      - Train: 2018-01-01 đến 2022-12-31
      - Validation: 2023-01-01 đến 2023-12-31
      - Test: 2024-01-01 đến 2025-12-31
    Fit StandardScaler chỉ trên tập Train và transform lên Val/Test.
    """
    print("\n--> Tiến hành phân chia Train / Validation / Test theo chuỗi thời gian...")
    splits = config["temporal"]["splits"]
    train_mask = (df["date"] >= splits["train_start"]) & (df["date"] <= splits["train_end"])
    val_mask = (df["date"] >= splits["val_start"]) & (df["date"] <= splits["val_end"])
    test_mask = (df["date"] >= splits["test_start"]) & (df["date"] <= splits["test_end"])

    df_train = df[train_mask].copy()
    df_val = df[val_mask].copy()
    df_test = df[test_mask].copy()

    total_samples = len(df_train) + len(df_val) + len(df_test)
    print(f"    - Train: {len(df_train):,} mẫu ({len(df_train)/total_samples*100:.1f}%) | {df_train['date'].min().date()} -> {df_train['date'].max().date()}")
    print(f"    - Val  : {len(df_val):,} mẫu ({len(df_val)/total_samples*100:.1f}%) | {df_val['date'].min().date()} -> {df_val['date'].max().date()}")
    print(f"    - Test : {len(df_test):,} mẫu ({len(df_test)/total_samples*100:.1f}%) | {df_test['date'].min().date()} -> {df_test['date'].max().date()}")

    scale_cols = [c for c in feature_cols if c not in ["cell_id"]]

    # Tính toán Mean và Std CHỈ TRÊN TẬP TRAIN (chống rò rỉ thông tin data leakage)
    scaler_params = {}
    for col in scale_cols:
        col_mean = float(df_train[col].mean())
        col_std = float(df_train[col].std())
        if col_std == 0.0 or np.isnan(col_std):
            col_std = 1.0
        scaler_params[col] = {"mean": col_mean, "std": col_std}

        # Áp dụng chuẩn hóa z-score (x - mean) / std
        df_train[f"{col}_scaled"] = (df_train[col] - col_mean) / col_std
        df_val[f"{col}_scaled"] = (df_val[col] - col_mean) / col_std
        df_test[f"{col}_scaled"] = (df_test[col] - col_mean) / col_std

    return df_train, df_val, df_test, scaler_params


def main():
    config = load_config()
    interim_parquet = PROJECT_ROOT / config["paths"]["interim_dir"] / "era5land_116cells_daily.parquet"
    processed_dir = PROJECT_ROOT / config["paths"]["processed_dir"]
    processed_dir.mkdir(parents=True, exist_ok=True)

    print(f"--> Đang đọc dữ liệu interim từ: {interim_parquet}")
    df_raw = pd.read_parquet(interim_parquet)

    # 1. Feature Engineering
    df_engineered, feature_cols, target_cols = engineer_features(df_raw, config)

    # 2. Time-series Split & Standardization
    df_train, df_val, df_test, scaler_params = split_and_scale(
        df_engineered, feature_cols, target_cols, config
    )

    # 3. Lưu trữ các tập dữ liệu ra processed/
    train_file = processed_dir / "train.parquet"
    val_file = processed_dir / "val.parquet"
    test_file = processed_dir / "test.parquet"
    scaler_file = processed_dir / "scaler_params.json"
    metadata_file = processed_dir / "features_metadata.json"

    print(f"\n--> Đang xuất dữ liệu ra định dạng Parquet...")
    df_train.to_parquet(train_file, index=False)
    df_val.to_parquet(val_file, index=False)
    df_test.to_parquet(test_file, index=False)

    with open(scaler_file, "w", encoding="utf-8") as f:
        json.dump(scaler_params, f, indent=2, ensure_ascii=False)

    # Metadata tổng hợp đặc tả dữ liệu sẵn sàng cho DL4J & Baselines
    meta = {
        "num_cells": 116,
        "train_samples": len(df_train),
        "val_samples": len(df_val),
        "test_samples": len(df_test),
        "feature_cols_raw": feature_cols,
        "feature_cols_scaled": [f"{c}_scaled" for c in feature_cols if c != "cell_id"],
        "static_spatial_cols": ["cell_id", "latitude", "longitude", "dist_tien_km", "dist_hau_km"],
        "target_cols": target_cols,
        "horizons": [1, 2, 3],
        "depth_layers": ["swvl1", "swvl2", "swvl3"],
    }
    with open(metadata_file, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)

    print(f"    [Xong] Train file: {train_file.name} ({train_file.stat().st_size / (1024*1024):.2f} MB)")
    print(f"    [Xong] Val file  : {val_file.name} ({val_file.stat().st_size / (1024*1024):.2f} MB)")
    print(f"    [Xong] Test file : {test_file.name} ({test_file.stat().st_size / (1024*1024):.2f} MB)")
    print(f"    [Xong] Scaler parameters: {scaler_file.name}")
    print(f"    [Xong] Features metadata: {metadata_file.name}")
    print("\n[HOÀN TẤT THÀNH CÔNG] Dữ liệu đã sẵn sàng 100% cho Baseline Models và DL4J!")


if __name__ == "__main__":
    main()
