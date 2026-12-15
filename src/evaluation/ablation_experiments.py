"""
Chương trình Thử nghiệm Khống chế (Controlled Ablation Suite) cho Dự Báo Độ Ẩm Đất ĐBSCL.
Giải quyết trực tiếp 5 câu hỏi khoa học từ phản biện:
1. Thử nghiệm 1 (Feature Parity): Cung cấp cho LSTM đầy đủ đặc trưng không gian tĩnh (latitude, longitude, dist_tien, dist_hau) giống hệt RF.
2. Thử nghiệm 2 (Loss Normalization): Đánh giá hàm tổn thất Target-Weighted MSE Loss (chuẩn hóa theo 1/sigma^2 từng tầng) để kiểm chứng giả thuyết Gradient Imbalance.
3. Thử nghiệm 3 (Drydown Duration Analysis): Phân rã sai số theo độ dài chuỗi ngày khô hạn liên tiếp (1, 2, 3, 4, 5, 6, 7+ ngày khô tp < 0.1mm).
4. Thử nghiệm 4 (Distance-to-River Analysis): Phân tích sai số tầng sâu SWVL3 theo cự ly tới sông Tiền/Hậu (0-10km, 10-20km, 20-40km, >40km).
5. Thử nghiệm 5 (Per-Cell Statistical Significance): Đánh giá paired-test và tỷ lệ thắng thua trên từng ô trong số 116 grid cells.
"""

import json
import sys
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from scipy import stats
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import rmse, mae, nse

DEVICE = torch.device("cpu")


class GeneralLSTM(nn.Module):
    def __init__(self, input_size: int, hidden_size: int = 64, num_layers: int = 2, output_size: int = 9, dropout: float = 0.1):
        super(GeneralLSTM, self).__init__()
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
        return self.fc2(self.relu(self.fc1(last_hidden)))


def build_sequences(df: pd.DataFrame, feature_cols: list, target_cols: list, seq_len: int = 7):
    X_list, y_list, idx_list = [], [], []
    for _, group in df.groupby("cell_id"):
        f_vals = group[feature_cols].values
        t_vals = group[target_cols].values
        indices = group.index.values
        n = len(group)
        if n < seq_len:
            continue
        for i in range(seq_len - 1, n):
            X_list.append(f_vals[i - seq_len + 1 : i + 1])
            y_list.append(t_vals[i])
            idx_list.append(indices[i])
    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.float32), np.array(idx_list)


def train_lstm_model(X_tr, y_tr, X_va, y_va, input_size, output_size, weights=None, epochs=8, lr=0.003):
    model = GeneralLSTM(input_size=input_size, hidden_size=64, num_layers=2, output_size=output_size, dropout=0.1).to(DEVICE)
    optimizer = torch.optim.Adam(model.parameters(), lr=lr, weight_decay=1e-5)
    
    # Chuẩn hóa trọng số hàm loss (nếu có)
    if weights is not None:
        loss_w = torch.tensor(weights, dtype=torch.float32).to(DEVICE)
        def loss_fn(pred, targ):
            return torch.mean(loss_w * (pred - targ) ** 2)
    else:
        loss_fn = nn.MSELoss()

    train_loader = DataLoader(TensorDataset(torch.tensor(X_tr), torch.tensor(y_tr)), batch_size=512, shuffle=True)
    val_loader = DataLoader(TensorDataset(torch.tensor(X_va), torch.tensor(y_va)), batch_size=512, shuffle=False)

    best_val_loss = float("inf")
    best_weights = None

    for epoch in range(1, epochs + 1):
        model.train()
        for bx, by in train_loader:
            optimizer.zero_grad()
            pred = model(bx)
            l = loss_fn(pred, by)
            l.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()

        # Validation
        model.eval()
        val_l = 0.0
        n_v = 0
        with torch.no_grad():
            for bx, by in val_loader:
                pred = model(bx)
                val_l += loss_fn(pred, by).item()
                n_v += 1
        avg_val_loss = val_l / n_v
        if avg_val_loss < best_val_loss:
            best_val_loss = avg_val_loss
            best_weights = {k: v.cpu().clone() for k, v in model.state_dict().items()}

    model.load_state_dict(best_weights)
    model.eval()
    return model


def main():
    processed_dir = PROJECT_ROOT / "data" / "processed"
    models_dir = PROJECT_ROOT / "models"
    reports_dir = PROJECT_ROOT / "reports"

    with open(processed_dir / "features_metadata.json", "r", encoding="utf-8") as f:
        meta = json.load(f)

    target_cols = meta["target_cols"]
    base_vars = [
        "t2m_scaled", "d2m_scaled", "stl1_scaled", "stl2_scaled", "ssrd_scaled",
        "tp_scaled", "et0_scaled", "swvl1_scaled", "swvl2_scaled", "swvl3_scaled"
    ]

    print("--> [1/6] Tải dữ liệu và chuẩn bị đặc trưng không gian tĩnh...")
    df_train = pd.read_parquet(processed_dir / "train.parquet")
    df_val = pd.read_parquet(processed_dir / "val.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")

    # Chuẩn hóa các biến không gian tĩnh dựa trên tập Train
    spatial_vars = ["dist_tien_km", "dist_hau_km", "latitude", "longitude"]
    for sv in spatial_vars:
        m = df_train[sv].mean()
        s = df_train[sv].std()
        df_train[f"{sv}_scaled"] = (df_train[sv] - m) / s
        df_val[f"{sv}_scaled"] = (df_val[sv] - m) / s
        df_test[f"{sv}_scaled"] = (df_test[sv] - m) / s

    spatial_scaled_vars = [f"{sv}_scaled" for sv in spatial_vars]
    parity_vars = base_vars + spatial_scaled_vars  # 14 biến (10 động + 4 không gian tĩnh)

    # 1. Tải mô hình Random Forest có sẵn
    rf_model = joblib.load(models_dir / "random_forest_baseline.joblib")
    pred_rf = rf_model.predict(df_test[meta["feature_cols_raw"]].values)

    # Xây dựng chuỗi dữ liệu cho LSTM Parity
    print("--> [2/6] Xây dựng chuỗi 7 ngày cho Feature Parity (14 biến)...")
    X_tr_par, y_tr, _ = build_sequences(df_train, parity_vars, target_cols)
    X_va_par, y_va, _ = build_sequences(df_val, parity_vars, target_cols)
    X_te_par, y_te, test_indices = build_sequences(df_test, parity_vars, target_cols)

    # Căn chỉnh test dataset
    df_eval = df_test.loc[test_indices].copy().reset_index(drop=True)
    pred_rf_aligned = pred_rf[test_indices - df_test.index[0]]
    y_true = y_te

    pred_pers = np.column_stack([
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
        df_eval["swvl1"].values, df_eval["swvl2"].values, df_eval["swvl3"].values,
    ])

    # Tải Single LSTM cũ (S0: 10 biến)
    X_te_base, _, _ = build_sequences(df_test, base_vars, target_cols)
    lstm_s0 = GeneralLSTM(input_size=10, hidden_size=64, num_layers=2, output_size=9)
    lstm_s0.load_state_dict(torch.load(models_dir / "single_lstm_baseline.pt", map_location=DEVICE))
    lstm_s0.eval()
    with torch.no_grad():
        pred_s0 = lstm_s0(torch.tensor(X_te_base)).numpy()

    # =========================================================================
    # EXPERIMENT 1: FEATURE PARITY (S1: LSTM + STATIC SPATIAL FEATURES)
    # =========================================================================
    print("--> [3/6] Huấn luyện LSTM-S1 (Feature Parity: 14 biến có cự ly sông & tọa độ)...")
    lstm_s1 = train_lstm_model(X_tr_par, y_tr, X_va_par, y_va, input_size=14, output_size=9, weights=None, epochs=8)
    with torch.no_grad():
        pred_s1 = lstm_s1(torch.tensor(X_te_par)).numpy()

    # =========================================================================
    # EXPERIMENT 2: LOSS NORMALIZATION / TARGET WEIGHTING
    # =========================================================================
    # Trọng số w_i = 1 / var(y_i) tính trên tập Train
    target_stds = np.std(y_tr, axis=0)
    target_weights = 1.0 / (target_stds ** 2 + 1e-6)
    target_weights = target_weights / np.mean(target_weights)  # Chuẩn hóa trung bình = 1
    print(f"    - Target Stds (Train): {np.round(target_stds, 4)}")
    print(f"    - Target Weights (Normalized Loss): {np.round(target_weights, 2)}")

    print("--> [4/6] Huấn luyện LSTM-S2 (Target-Weighted Loss trên 14 biến)...")
    lstm_s2 = train_lstm_model(X_tr_par, y_tr, X_va_par, y_va, input_size=14, output_size=9, weights=target_weights, epochs=8)
    with torch.no_grad():
        pred_s2 = lstm_s2(torch.tensor(X_te_par)).numpy()

    # Bảng kết quả Feature Parity & Loss Normalization
    parity_rows = []
    for i, t in enumerate(target_cols):
        r_pers = rmse(y_true[:, i], pred_pers[:, i])
        r_rf = rmse(y_true[:, i], pred_rf_aligned[:, i])
        r_s0 = rmse(y_true[:, i], pred_s0[:, i])
        r_s1 = rmse(y_true[:, i], pred_s1[:, i])
        r_s2 = rmse(y_true[:, i], pred_s2[:, i])

        parity_rows.append({
            "Target": t,
            "RMSE_Pers": r_pers,
            "RMSE_RF": r_rf,
            "RMSE_LSTM_Base(S0)": r_s0,
            "RMSE_LSTM_Parity(S1)": r_s1,
            "RMSE_LSTM_Weighted(S2)": r_s2,
            "PSS_RF(%)": (1 - r_rf/r_pers)*100,
            "PSS_S0(%)": (1 - r_s0/r_pers)*100,
            "PSS_S1(%)": (1 - r_s1/r_pers)*100,
            "PSS_S2(%)": (1 - r_s2/r_pers)*100,
            "Delta_S1_vs_S0(%)": (1 - r_s1/r_s0)*100,
            "Delta_S2_vs_S1(%)": (1 - r_s2/r_s1)*100,
        })
    df_parity = pd.DataFrame(parity_rows)
    df_parity.to_csv(reports_dir / "ablation_feature_parity.csv", index=False)

    print("\n" + "=" * 90)
    print("   KẾT QUẢ ABLATION 1 & 2: FEATURE PARITY (S1) & LOSS WEIGHTING (S2)")
    print("=" * 90)
    print(df_parity[["Target", "RMSE_Pers", "RMSE_RF", "RMSE_LSTM_Base(S0)", "RMSE_LSTM_Parity(S1)", "RMSE_LSTM_Weighted(S2)", "PSS_S1(%)", "PSS_S2(%)"]].to_string(index=False))

    # =========================================================================
    # EXPERIMENT 3: DRYDOWN DURATION ANALYSIS (tp < 0.1 mm)
    # =========================================================================
    print("\n--> [5/6] Phân tích Drydown Duration (1, 2, 3, 4, 5, 6, 7+ ngày khô liên tiếp)...")
    # Tính số ngày khô liên tiếp trước thời điểm t cho từng cell
    df_eval["is_dry"] = (df_eval["tp"] < 0.1).astype(int)
    # Tính chuỗi khô liên tiếp
    dry_streak = []
    for _, g in df_eval.groupby("cell_id"):
        streak = 0
        for val in g["is_dry"].values:
            if val == 1:
                streak += 1
            else:
                streak = 0
            dry_streak.append(streak)
    df_eval["dry_streak"] = dry_streak

    drydown_rows = []
    for streak_len in [1, 2, 3, 4, 5, 6, 7]:
        if streak_len < 7:
            mask_streak = (df_eval["dry_streak"] == streak_len).values
            label = f"{streak_len} dry days"
        else:
            mask_streak = (df_eval["dry_streak"] >= 7).values
            label = ">= 7 dry days"

        n_s = np.sum(mask_streak)
        if n_s < 20:
            continue

        for h_idx, h_name in [(0, "swvl1_t1"), (3, "swvl1_t2"), (6, "swvl1_t3")]:
            r_p = rmse(y_true[mask_streak, h_idx], pred_pers[mask_streak, h_idx])
            r_rf = rmse(y_true[mask_streak, h_idx], pred_rf_aligned[mask_streak, h_idx])
            r_s1 = rmse(y_true[mask_streak, h_idx], pred_s1[mask_streak, h_idx])

            drydown_rows.append({
                "Drydown_Length": label,
                "Samples": n_s,
                "Target": h_name,
                "RMSE_Pers": r_p,
                "RMSE_RF": r_rf,
                "RMSE_LSTM_S1": r_s1,
                "PSS_RF(%)": (1 - r_rf / r_p) * 100,
                "PSS_LSTM(%)": (1 - r_s1 / r_p) * 100,
                "LSTM_vs_RF(%)": (1 - r_s1 / r_rf) * 100,
                "Best": "LSTM" if r_s1 < r_rf else ("RF" if r_rf < r_p else "Persistence")
            })

    df_drydown = pd.DataFrame(drydown_rows)
    df_drydown.to_csv(reports_dir / "drydown_length_analysis.csv", index=False)
    print(df_drydown[["Drydown_Length", "Target", "Samples", "RMSE_Pers", "RMSE_RF", "RMSE_LSTM_S1", "LSTM_vs_RF(%)", "Best"]].to_string(index=False))

    # =========================================================================
    # EXPERIMENT 4: DISTANCE TO RIVER ERROR ANALYSIS (SWVL3)
    # =========================================================================
    print("\n--> [6/6] Phân tích sai số tầng sâu SWVL3 theo Cự ly tới Sông Tiền / Sông Hậu...")
    min_dist_river = np.minimum(df_eval["dist_tien_km"].values, df_eval["dist_hau_km"].values)
    df_eval["min_dist_river_km"] = min_dist_river

    dist_bins = [
        ("0 - 10 km", min_dist_river < 10.0),
        ("10 - 20 km", (min_dist_river >= 10.0) & (min_dist_river < 20.0)),
        ("20 - 40 km", (min_dist_river >= 20.0) & (min_dist_river < 40.0)),
        ("> 40 km", min_dist_river >= 40.0),
    ]

    dist_rows = []
    # Khảo sát SWVL3_T1 (index 2) và SWVL3_T3 (index 8)
    for d_label, d_mask in dist_bins:
        n_d = np.sum(d_mask)
        if n_d == 0:
            continue
        for h_idx, h_name in [(2, "swvl3_t1"), (8, "swvl3_t3")]:
            r_p = rmse(y_true[d_mask, h_idx], pred_pers[d_mask, h_idx])
            r_rf = rmse(y_true[d_mask, h_idx], pred_rf_aligned[d_mask, h_idx])
            r_s0 = rmse(y_true[d_mask, h_idx], pred_s0[d_mask, h_idx])
            r_s1 = rmse(y_true[d_mask, h_idx], pred_s1[d_mask, h_idx])

            dist_rows.append({
                "Distance_Band": d_label,
                "Samples": n_d,
                "Target": h_name,
                "RMSE_Pers": r_p,
                "RMSE_RF": r_rf,
                "RMSE_LSTM_Base(S0)": r_s0,
                "RMSE_LSTM_Parity(S1)": r_s1,
                "PSS_RF(%)": (1 - r_rf/r_p)*100,
                "PSS_S0(%)": (1 - r_s0/r_p)*100,
                "PSS_S1(%)": (1 - r_s1/r_p)*100,
                "S1_gain_over_S0(%)": (1 - r_s1/r_s0)*100,
            })
    df_dist = pd.DataFrame(dist_rows)
    df_dist.to_csv(reports_dir / "distance_to_river_analysis.csv", index=False)
    print(df_dist[["Distance_Band", "Target", "Samples", "RMSE_Pers", "RMSE_RF", "RMSE_LSTM_Base(S0)", "RMSE_LSTM_Parity(S1)", "PSS_S1(%)", "S1_gain_over_S0(%)"]].to_string(index=False))

    # =========================================================================
    # EXPERIMENT 5: PER-CELL PAIRED T-TEST ACROSS 116 CELLS
    # =========================================================================
    cell_rows = []
    for c_id, grp in df_eval.groupby("cell_id"):
        c_idx = grp.index.values
        # swvl1_t3 (index 6)
        r_rf_c = rmse(y_true[c_idx, 6], pred_rf_aligned[c_idx, 6])
        r_s1_c = rmse(y_true[c_idx, 6], pred_s1[c_idx, 6])
        r_p_c = rmse(y_true[c_idx, 6], pred_pers[c_idx, 6])
        cell_rows.append({
            "cell_id": c_id,
            "dist_tien": grp["dist_tien_km"].iloc[0],
            "dist_hau": grp["dist_hau_km"].iloc[0],
            "RMSE_Pers": r_p_c,
            "RMSE_RF": r_rf_c,
            "RMSE_LSTM_S1": r_s1_c,
            "Diff_RF_minus_LSTM": r_rf_c - r_s1_c,
            "Winner": "LSTM" if r_s1_c < r_rf_c else "RF"
        })
    df_cells = pd.DataFrame(cell_rows)
    df_cells.to_csv(reports_dir / "per_cell_paired_comparison.csv", index=False)

    t_stat, p_val = stats.ttest_rel(df_cells["RMSE_RF"], df_cells["RMSE_LSTM_S1"])
    lstm_wins = np.sum(df_cells["Winner"] == "LSTM")
    rf_wins = np.sum(df_cells["Winner"] == "RF")
    print(f"\n--> [Per-Cell Test for swvl1_t3 trên 116 ô]: LSTM thắng {lstm_wins}/116 ô ({lstm_wins/116*100:.1f}%), RF thắng {rf_wins}/116 ô.")
    print(f"    Paired t-test: t-stat = {t_stat:.4f}, p-value = {p_val:.4e} (p < 0.05: có ý nghĩa thống kê)")

    print("\n[HOÀN TẤT TOÀN BỘ 5 THỰC NGHIỆM KHỐNG CHẾ ABLATION!]")


if __name__ == "__main__":
    main()
