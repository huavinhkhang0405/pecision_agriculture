"""
Tổng hợp và so sánh kết quả 3 mô hình Baseline:
1. Persistence (Quán tính)
2. Random Forest Regressor (Rừng ngẫu nhiên)
3. Single LSTM (LSTM đơn luồng không nhúng không gian)
"""

from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def main():
    reports_dir = PROJECT_ROOT / "reports"

    pers_file = reports_dir / "persistence_metrics.csv"
    rf_file = reports_dir / "random_forest_metrics.csv"
    lstm_file = reports_dir / "single_lstm_metrics.csv"

    dfs = []
    if pers_file.exists():
        dfs.append(pd.read_csv(pers_file))
    if rf_file.exists():
        dfs.append(pd.read_csv(rf_file))
    if lstm_file.exists():
        dfs.append(pd.read_csv(lstm_file))

    df_all = pd.concat(dfs, ignore_index=True)
    df_test = df_all[df_all["Split"].str.contains("Test")].copy()

    # Bảng Pivot so sánh RMSE giữa các model
    pivot_rmse = df_test.pivot(index="Target", columns="Model", values="RMSE (m3/m3)")
    pivot_nse = df_test.pivot(index="Target", columns="Model", values="NSE")
    pivot_mae = df_test.pivot(index="Target", columns="Model", values="MAE (m3/m3)")

    print("\n" + "=" * 80)
    print("         BẢNG TỔNG HỢP SO SÁNH CÁC BASELINE TRÊN TẬP TEST (2024-2025)")
    print("=" * 80)

    print("\n>>> 1. RMSE (m3/m3) - Càng nhỏ càng tốt:")
    print(pivot_rmse.to_string())

    print("\n>>> 2. Nash-Sutcliffe Efficiency (NSE) - Càng gần 1 càng tốt:")
    print(pivot_nse.to_string())

    print("\n>>> 3. MAE (m3/m3) - Càng nhỏ càng tốt:")
    print(pivot_mae.to_string())

    # Tính trung bình theo từng horizon
    print("\n" + "-" * 80)
    print(">>> TRUNG BÌNH THEO TỪNG CHÂN TRỜI DỰ BÁO (HORIZONS)")
    print("-" * 80)
    for h in [1, 2, 3]:
        sub = df_test[df_test["Target"].str.endswith(f"t{h}")]
        mean_h = sub.groupby("Model")[["RMSE (m3/m3)", "MAE (m3/m3)", "NSE"]].mean()
        print(f"\n[Chân trời T+{h}]:")
        print(mean_h.to_string())

    out_csv = reports_dir / "baseline_benchmark_results.csv"
    df_test.to_csv(out_csv, index=False)
    print(f"\n--> Báo cáo tổng hợp đã lưu tại: {out_csv}")


if __name__ == "__main__":
    main()
