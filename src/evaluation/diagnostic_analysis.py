"""
Phân tích Chẩn đoán Chuyên sâu & Nâng cấp Thực nghiệm (Diagnostic Matrix & Error Regimes).
Bao gồm:
1. Tính toán Bảng Persistence Skill Score (PSS) chi tiết cho toàn bộ 9 targets.
2. Đánh giá theo Chế độ thời tiết (Regime-based Evaluation):
   - Chế độ Mưa lớn (Heavy Rain: tp >= 25 mm/ngày)
   - Chế độ Hạn bà chằn / Mùa khô (Dry Spell: tp == 0 trong các tháng mùa khô 1-4)
   - Chế độ Bình thường (Normal: 0 < tp < 25 mm/ngày)
3. Đánh giá Baseline Khí hậu học (Climatology / Seasonal Persistence) & Heuristic Cân bằng nước.
4. Kiểm toán Vi phạm Vật lý (Physical Bounds & Water Balance Residual E_wb) của các Baseline.
"""

import json
import sys
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import rmse, mae, nse, r2_score, water_balance_residual


class SingleLSTM(nn.Module):
    def __init__(self, input_size: int = 10, hidden_size: int = 64, num_layers: int = 2, output_size: int = 9, dropout: float = 0.1):
        super(SingleLSTM, self).__init__()
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        self.fc1 = nn.Linear(hidden_size, 32)
        self.relu = nn.ReLU()
        self.fc2 = nn.Linear(32, output_size)

    def forward(self, x):
        out, _ = self.lstm(x)
        last_hidden = out[:, -1, :]
        feat = self.relu(self.fc1(last_hidden))
        return self.fc2(feat)


def build_sequences_per_cell(df: pd.DataFrame, feature_cols: list, target_cols: list, seq_len: int = 7):
    X_list, y_list, idx_list = [], [], []
    for _, group in df.groupby("cell_id"):
        feat_vals = group[feature_cols].values
        targ_vals = group[target_cols].values
        indices = group.index.values
        n = len(group)
        if n < seq_len:
            continue
        for i in range(seq_len - 1, n):
            X_list.append(feat_vals[i - seq_len + 1 : i + 1])
            y_list.append(targ_vals[i])
            idx_list.append(indices[i])
    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.float32), np.array(idx_list)


def main():
    processed_dir = PROJECT_ROOT / "data" / "processed"
    models_dir = PROJECT_ROOT / "models"
    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    with open(processed_dir / "features_metadata.json", "r", encoding="utf-8") as f:
        meta = json.load(f)

    feature_cols = meta["feature_cols_raw"]
    target_cols = meta["target_cols"]
    input_vars = [
        "t2m_scaled", "d2m_scaled", "stl1_scaled", "stl2_scaled", "ssrd_scaled",
        "tp_scaled", "et0_scaled", "swvl1_scaled", "swvl2_scaled", "swvl3_scaled"
    ]

    print("--> Đang tải dữ liệu Train và Test...")
    df_train = pd.read_parquet(processed_dir / "train.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")

    # 1. Tải mô hình Random Forest
    rf_model = joblib.load(models_dir / "random_forest_baseline.joblib")
    pred_rf = rf_model.predict(df_test[feature_cols].values)

    # 2. Tải mô hình Single LSTM
    device = torch.device("cpu")
    lstm_model = SingleLSTM(input_size=len(input_vars), hidden_size=64, num_layers=2, output_size=len(target_cols))
    lstm_model.load_state_dict(torch.load(models_dir / "single_lstm_baseline.pt", map_location=device))
    lstm_model.eval()

    X_test_seq, y_test_seq, test_seq_indices = build_sequences_per_cell(df_test, input_vars, target_cols, seq_len=7)
    with torch.no_grad():
        pred_lstm_raw = lstm_model(torch.tensor(X_test_seq)).numpy()

    # Căn chỉnh index giữa test dataset và chuỗi sequence của LSTM
    df_eval = df_test.loc[test_seq_indices].copy().reset_index(drop=True)
    pred_rf_aligned = pred_rf[test_seq_indices - df_test.index[0]]
    pred_lstm = pred_lstm_raw
    y_true = df_eval[target_cols].values

    # Persistence predictions
    pred_pers = np.column_stack([
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
    ])

    # 3. Baseline Climatology (Seasonal Mean theo Day-of-Year từ tập Train)
    print("--> Tính toán Climatology Baseline...")
    climatology = df_train.groupby(["cell_id", "doy_sin", "doy_cos"])[["swvl1", "swvl2", "swvl3"]].mean().reset_index()
    doy_clim = df_train.groupby(df_train["date"].dt.dayofyear)[["swvl1", "swvl2", "swvl3"]].mean()
    test_doy = df_eval["date"].dt.dayofyear.values
    clim_swvl1 = np.array([doy_clim.loc[d, "swvl1"] for d in test_doy])
    clim_swvl2 = np.array([doy_clim.loc[d, "swvl2"] for d in test_doy])
    clim_swvl3 = np.array([doy_clim.loc[d, "swvl3"] for d in test_doy])
    pred_clim = np.column_stack([
        clim_swvl1, clim_swvl2, clim_swvl3,
        clim_swvl1, clim_swvl2, clim_swvl3,
        clim_swvl1, clim_swvl2, clim_swvl3,
    ])

    # =========================================================================
    # THỰC NGHIỆM 1: BẢNG PERSISTENCE SKILL SCORE (PSS)
    # =========================================================================
    pss_rows = []
    for i, t in enumerate(target_cols):
        r_pers = rmse(y_true[:, i], pred_pers[:, i])
        r_rf = rmse(y_true[:, i], pred_rf_aligned[:, i])
        r_lstm = rmse(y_true[:, i], pred_lstm[:, i])
        r_clim = rmse(y_true[:, i], pred_clim[:, i])

        pss_rf = (1.0 - (r_rf / r_pers)) * 100.0
        pss_lstm = (1.0 - (r_lstm / r_pers)) * 100.0
        pss_clim = (1.0 - (r_clim / r_pers)) * 100.0

        pss_rows.append({
            "Target": t,
            "RMSE_Pers": r_pers,
            "RMSE_Clim": r_clim,
            "RMSE_RF": r_rf,
            "RMSE_LSTM": r_lstm,
            "PSS_RF (%)": pss_rf,
            "PSS_LSTM (%)": pss_lstm,
            "PSS_Clim (%)": pss_clim,
            "Winner": "LSTM" if r_lstm < r_rf else "RF"
        })

    df_pss = pd.DataFrame(pss_rows)
    df_pss.to_csv(reports_dir / "persistence_skill_matrix.csv", index=False)
    print("\n" + "=" * 85)
    print("      BẢNG PERSISTENCE SKILL SCORE (PSS = 1 - RMSE_model / RMSE_pers)")
    print("=" * 85)
    print(df_pss[["Target", "RMSE_Pers", "RMSE_RF", "RMSE_LSTM", "PSS_RF (%)", "PSS_LSTM (%)", "Winner"]].to_string(index=False))

    # =========================================================================
    # THỰC NGHIỆM 2: PHÂN TÍCH THEO CHẾ ĐỘ THỜI TIẾT (ERROR REGIMES)
    # =========================================================================
    print("\n" + "=" * 85)
    print("      PHÂN TÍCH HIỆU NĂNG THEO CHẾ ĐỘ THỜI TIẾT (ERROR REGIMES)")
    print("=" * 85)

    mask_heavy_rain = (df_eval["tp"] >= 25.0).values
    mask_dry_spell = ((df_eval["tp"] == 0.0) & (df_eval["month"].isin([1, 2, 3, 4]))).values
    mask_normal = (~mask_heavy_rain & ~mask_dry_spell)

    regimes = {
        "Heavy Rain (tp >= 25 mm)": mask_heavy_rain,
        "Dry Spell (tp == 0, dry season)": mask_dry_spell,
        "Normal Regime": mask_normal
    }

    regime_results = []
    for reg_name, mask in regimes.items():
        n_samples = np.sum(mask)
        if n_samples == 0:
            continue
        y_sub = y_true[mask]
        pers_sub = pred_pers[mask]
        rf_sub = pred_rf_aligned[mask]
        lstm_sub = pred_lstm[mask]

        # Đánh giá riêng cho tầng mặt SWVL1 (tầng nhạy cảm nhất với thời tiết)
        # swvl1_t1 (index 0), swvl1_t2 (index 3), swvl1_t3 (index 6)
        for h_idx, h_name in [(0, "swvl1_t1"), (3, "swvl1_t2"), (6, "swvl1_t3")]:
            r_p = rmse(y_sub[:, h_idx], pers_sub[:, h_idx])
            r_rf = rmse(y_sub[:, h_idx], rf_sub[:, h_idx])
            r_lstm = rmse(y_sub[:, h_idx], lstm_sub[:, h_idx])

            regime_results.append({
                "Regime": reg_name,
                "Samples": n_samples,
                "Target": h_name,
                "RMSE_Pers": r_p,
                "RMSE_RF": r_rf,
                "RMSE_LSTM": r_lstm,
                "RF_Advantage_over_Pers (%)": (1 - r_rf/r_p)*100,
                "LSTM_Advantage_over_Pers (%)": (1 - r_lstm/r_p)*100,
                "LSTM_vs_RF (%)": (1 - r_lstm/r_rf)*100,
                "Best": "LSTM" if r_lstm < r_rf else "RF"
            })

    df_regime = pd.DataFrame(regime_results)
    df_regime.to_csv(reports_dir / "regime_evaluation.csv", index=False)
    print(df_regime[["Regime", "Target", "Samples", "RMSE_Pers", "RMSE_RF", "RMSE_LSTM", "LSTM_vs_RF (%)", "Best"]].to_string(index=False))

    # =========================================================================
    # THỰC NGHIỆM 3: KIỂM TOÁN TÍNH PHÙ HỢP VẬT LÝ & VI PHẠM CÂN BẰNG NƯỚC
    # =========================================================================
    print("\n" + "=" * 85)
    print("      KIỂM TOÁN TÍNH PHÙ HỢP VẬT LÝ & SAI SỐ CÂN BẰNG NƯỚC (E_WB)")
    print("=" * 85)

    # Đánh giá cho bước T+1: swvl1_t1 (0), swvl2_t1 (1), swvl3_t1 (2)
    p_t1 = df_eval["tp"].values
    et0_t1 = df_eval["et0"].values

    # Tính trữ lượng nước đất S (mm)
    s_t0 = 1000.0 * (0.07 * df_eval["swvl1"].values + 0.21 * df_eval["swvl2"].values + 0.72 * df_eval["swvl3"].values)

    s_true = 1000.0 * (0.07 * y_true[:, 0] + 0.21 * y_true[:, 1] + 0.72 * y_true[:, 2])
    s_rf = 1000.0 * (0.07 * pred_rf_aligned[:, 0] + 0.21 * pred_rf_aligned[:, 1] + 0.72 * pred_rf_aligned[:, 2])
    s_lstm = 1000.0 * (0.07 * pred_lstm[:, 0] + 0.21 * pred_lstm[:, 1] + 0.72 * pred_lstm[:, 2])
    s_pers = 1000.0 * (0.07 * pred_pers[:, 0] + 0.21 * pred_pers[:, 1] + 0.72 * pred_pers[:, 2])

    delta_s_true = s_true - s_t0
    delta_s_rf = s_rf - s_t0
    delta_s_lstm = s_lstm - s_t0
    delta_s_pers = s_pers - s_t0

    flux = p_t1 - et0_t1

    # Residuals
    res_true = np.abs(delta_s_true - flux)
    res_rf = np.abs(delta_s_rf - flux)
    res_lstm = np.abs(delta_s_lstm - flux)
    res_pers = np.abs(delta_s_pers - flux)

    # Tỷ lệ vi phạm vật lý: Tăng ẩm đất vô căn cứ (Delta S > 5 mm trong khi không có mưa tp == 0 và bốc hơi cao)
    violation_rf = np.mean((delta_s_rf > 2.0) & (p_t1 == 0.0)) * 100.0
    violation_lstm = np.mean((delta_s_lstm > 2.0) & (p_t1 == 0.0)) * 100.0
    violation_true = np.mean((delta_s_true > 2.0) & (p_t1 == 0.0)) * 100.0

    wb_audit = pd.DataFrame([
        {"Model": "Ground Truth (ERA5)", "Mean_E_wb (mm)": np.mean(res_true), "Median_E_wb (mm)": np.median(res_true), "P90_E_wb (mm)": np.percentile(res_true, 90), "Ghost_Moisture_Gain_Rate (%)": violation_true},
        {"Model": "Persistence", "Mean_E_wb (mm)": np.mean(res_pers), "Median_E_wb (mm)": np.median(res_pers), "P90_E_wb (mm)": np.percentile(res_pers, 90), "Ghost_Moisture_Gain_Rate (%)": 0.0},
        {"Model": "Random Forest", "Mean_E_wb (mm)": np.mean(res_rf), "Median_E_wb (mm)": np.median(res_rf), "P90_E_wb (mm)": np.percentile(res_rf, 90), "Ghost_Moisture_Gain_Rate (%)": violation_rf},
        {"Model": "Single LSTM", "Mean_E_wb (mm)": np.mean(res_lstm), "Median_E_wb (mm)": np.median(res_lstm), "P90_E_wb (mm)": np.percentile(res_lstm, 90), "Ghost_Moisture_Gain_Rate (%)": violation_lstm},
    ])
    wb_audit.to_csv(reports_dir / "water_balance_audit.csv", index=False)
    print(wb_audit.to_string(index=False))

    print("\n[HOÀN TẤT CHẨN ĐOÁN] Toàn bộ dữ liệu thực nghiệm đã sẵn sàng để phản hồi khoa học!")


if __name__ == "__main__":
    main()
