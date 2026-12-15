"""
Mô hình Baseline 2: Multi-output Random Forest Regressor.
Được huấn luyện trên tập Train (2018-2022) và đánh giá trên Validation (2023) & Test (2024-2025).
Mô hình dự báo đồng thời 9 targets (3 tầng đất x 3 bước thời gian).
"""

import json
import sys
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import compute_metrics_df


def main():
    processed_dir = PROJECT_ROOT / "data" / "processed"
    models_dir = PROJECT_ROOT / "models"
    reports_dir = PROJECT_ROOT / "reports"
    models_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    # 1. Đọc metadata
    with open(processed_dir / "features_metadata.json", "r", encoding="utf-8") as f:
        meta = json.load(f)

    feature_cols = meta["feature_cols_raw"]
    target_cols = meta["target_cols"]

    print("--> Đang tải dữ liệu Train, Validation, Test...")
    t0 = time.time()
    df_train = pd.read_parquet(processed_dir / "train.parquet")
    df_val = pd.read_parquet(processed_dir / "val.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")
    print(f"    - Thời gian tải dữ liệu: {time.time() - t0:.2f}s")

    X_train = df_train[feature_cols].values
    y_train = df_train[target_cols].values

    X_val = df_val[feature_cols].values
    y_val = df_val[target_cols].values

    X_test = df_test[feature_cols].values
    y_test = df_test[target_cols].values

    print(f"--> Khởi tạo Random Forest: n_estimators=60, max_depth=15, min_samples_leaf=8, n_jobs=4...")
    rf = RandomForestRegressor(
        n_estimators=60,
        max_depth=15,
        min_samples_leaf=8,
        max_features=0.6,
        n_jobs=4,
        random_state=42,
        verbose=1
    )

    print("--> Bắt đầu huấn luyện Random Forest...")
    t_train = time.time()
    rf.fit(X_train, y_train)
    train_duration = time.time() - t_train
    print(f"    [Xong] Huấn luyện hoàn tất trong: {train_duration:.2f}s")

    # Lưu model
    model_path = models_dir / "random_forest_baseline.joblib"
    joblib.dump(rf, model_path)
    print(f"    - Đã lưu mô hình tại: {model_path} ({model_path.stat().st_size / (1024*1024):.2f} MB)")

    # Dự báo trên Val và Test
    print("--> Đánh giá trên tập Validation (2023)...")
    pred_val = rf.predict(X_val)
    val_metrics = compute_metrics_df(y_val, pred_val, target_cols, model_name="RandomForest", split_name="Validation (2023)")

    print("--> Đánh giá trên tập Test (2024-2025)...")
    pred_test = rf.predict(X_test)
    test_metrics = compute_metrics_df(y_test, pred_test, target_cols, model_name="RandomForest", split_name="Test (2024-2025)")

    combined_metrics = pd.concat([val_metrics, test_metrics], ignore_index=True)
    out_csv = reports_dir / "random_forest_metrics.csv"
    combined_metrics.to_csv(out_csv, index=False)

    print(f"\n[KẾT QUẢ RANDOM FOREST BASELINE TRÊN TẬP TEST (2024-2025)]")
    print(test_metrics[["Target", "RMSE (m3/m3)", "MAE (m3/m3)", "NSE", "R2"]].to_string(index=False))

    # So sánh với Persistence
    pers_csv = reports_dir / "persistence_metrics.csv"
    if pers_csv.exists():
        df_pers = pd.read_csv(pers_csv)
        pers_test = df_pers[df_pers["Split"] == "Test (2024-2025)"].set_index("Target")
        rf_test = test_metrics.set_index("Target")

        diff = pd.DataFrame({
            "Target": rf_test.index,
            "Pers_RMSE": pers_test.loc[rf_test.index, "RMSE (m3/m3)"],
            "RF_RMSE": rf_test["RMSE (m3/m3)"],
            "RMSE_Improvement (%)": ((pers_test.loc[rf_test.index, "RMSE (m3/m3)"] - rf_test["RMSE (m3/m3)"]) / pers_test.loc[rf_test.index, "RMSE (m3/m3)"]) * 100,
            "Pers_NSE": pers_test.loc[rf_test.index, "NSE"],
            "RF_NSE": rf_test["NSE"],
        })
        print("\n[BẢNG ĐỐI SÁNH: RANDOM FOREST VS PERSISTENCE BASELINE TRÊN TẬP TEST]")
        print(diff.to_string(index=False))

    print(f"\n--> Báo cáo chi tiết đã lưu tại: {out_csv}")


if __name__ == "__main__":
    main()
