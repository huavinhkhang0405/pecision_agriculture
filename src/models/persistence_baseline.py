"""
Mô hình Baseline 1: Persistence (Mô hình Quán tính / Dự báo không đổi).
Giả định căn bản: Độ ẩm đất tại T+1, T+2, T+3 bằng chính giá trị đo được tại thời điểm hiện tại T.
Mô hình này là chuẩn đối sánh tối thiểu (Sanity Benchmark) mà mọi mô hình ML/DL phải vượt qua.
"""

import sys
from pathlib import Path
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import compute_metrics_df, rmse, mae, nse, r2_score


def evaluate_persistence(df: pd.DataFrame, split_name: str = "Test") -> pd.DataFrame:
    target_cols = [
        "target_swvl1_t1", "target_swvl2_t1", "target_swvl3_t1",
        "target_swvl1_t2", "target_swvl2_t2", "target_swvl3_t2",
        "target_swvl1_t3", "target_swvl2_t3", "target_swvl3_t3",
    ]

    # Dự báo quán tính: y_pred cho cả T+1, T+2, T+3 của từng tầng đất chính là swvl1, swvl2, swvl3 tại t0
    preds = np.column_stack([
        df["swvl1"].values,  # T+1 swvl1
        df["swvl2"].values,  # T+1 swvl2
        df["swvl3"].values,  # T+1 swvl3
        df["swvl1"].values,  # T+2 swvl1
        df["swvl2"].values,  # T+2 swvl2
        df["swvl3"].values,  # T+2 swvl3
        df["swvl1"].values,  # T+3 swvl1
        df["swvl2"].values,  # T+3 swvl2
        df["swvl3"].values,  # T+3 swvl3
    ])
    y_true = df[target_cols].values

    df_metrics = compute_metrics_df(y_true, preds, target_cols, model_name="Persistence", split_name=split_name)
    return df_metrics


def main():
    processed_dir = PROJECT_ROOT / "data" / "processed"
    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    print("--> Đang tải dữ liệu Validation và Test...")
    df_val = pd.read_parquet(processed_dir / "val.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")

    print("--> Đánh giá mô hình Persistence...")
    val_metrics = evaluate_persistence(df_val, split_name="Validation (2023)")
    test_metrics = evaluate_persistence(df_test, split_name="Test (2024-2025)")

    combined_metrics = pd.concat([val_metrics, test_metrics], ignore_index=True)
    out_csv = reports_dir / "persistence_metrics.csv"
    combined_metrics.to_csv(out_csv, index=False)

    print(f"\n[KẾT QUẢ PERSISTENCE BASELINE TRÊN TẬP TEST (2024-2025)]")
    print(test_metrics[["Target", "RMSE (m3/m3)", "MAE (m3/m3)", "NSE", "R2"]].to_string(index=False))

    # Tính trung bình theo Horizon
    for h in [1, 2, 3]:
        sub = test_metrics[test_metrics["Target"].str.endswith(f"t{h}")]
        print(f"  * Horizon T+{h} Trung bình: RMSE = {sub['RMSE (m3/m3)'].mean():.4f} | MAE = {sub['MAE (m3/m3)'].mean():.4f} | NSE = {sub['NSE'].mean():.4f}")

    print(f"\n--> Báo cáo chi tiết đã lưu tại: {out_csv}")


if __name__ == "__main__":
    main()
