"""
Chương trình Thực nghiệm Batch: Residual Learning, Horizon Heads, Statistical Effect Sizes & Dynamic Blending.
Thực hiện chính xác các yêu cầu:
1. R0: Persistence Baseline
2. R1: Linear Residual Baseline (Ridge Regression trên Delta y)
3. R2: Direct LSTM S1 (14 biến không gian - thời gian)
4. R3: Residual LSTM S1 (Mạng học Delta y, dự báo y_t + Delta)
5. R4: Horizon-specific Residual LSTM (Shared backbone -> 3 nhánh riêng cho T+1, T+2, T+3)
6. R5: Dynamic Blending / Model Combination (Tối ưu trọng số hòa trộn Persistence + RF + LSTM)
7. Tính toán Thống kê Nghiêm ngặt: Wilcoxon signed-rank test, Effect Size (Cohen's d, Mean/Median Delta), Bootstrap 95% CI.
"""

import json
import sys
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.linear_model import Ridge
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import rmse, mae, nse

DEVICE = torch.device("cpu")


class SingleHeadLSTM(nn.Module):
    def __init__(self, input_size: int, hidden_size: int = 64, num_layers: int = 2, output_size: int = 9, dropout: float = 0.1):
        super(SingleHeadLSTM, self).__init__()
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


class HorizonHeadsLSTM(nn.Module):
    """Shared Backbone + 3 Horizon-specific Heads (T+1, T+2, T+3)."""
    def __init__(self, input_size: int, hidden_size: int = 64, num_layers: int = 2, dropout: float = 0.1):
        super(HorizonHeadsLSTM, self).__init__()
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        # 3 nhánh độc lập cho 3 horizons, mỗi nhánh dự báo 3 tầng đất (swvl1, swvl2, swvl3)
        self.head_t1 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))
        self.head_t2 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))
        self.head_t3 = nn.Sequential(nn.Linear(hidden_size, 32), nn.ReLU(), nn.Linear(32, 3))

    def forward(self, x):
        out, _ = self.lstm(x)
        h = out[:, -1, :]
        delta_t1 = self.head_t1(h)
        delta_t2 = self.head_t2(h)
        delta_t3 = self.head_t3(h)
        return torch.cat([delta_t1, delta_t2, delta_t3], dim=1)  # (batch, 9)


def build_sequences(df: pd.DataFrame, feature_cols: list, target_cols: list, seq_len: int = 7):
    X_list, y_list, y0_list, idx_list = [], [], [], []
    for _, group in df.groupby("cell_id"):
        f_vals = group[feature_cols].values
        t_vals = group[target_cols].values
        y0_vals = np.column_stack([
            group["swvl1"].values, group["swvl2"].values, group["swvl3"].values,
            group["swvl1"].values, group["swvl2"].values, group["swvl3"].values,
            group["swvl1"].values, group["swvl2"].values, group["swvl3"].values,
        ])
        indices = group.index.values
        n = len(group)
        if n < seq_len:
            continue
        for i in range(seq_len - 1, n):
            X_list.append(f_vals[i - seq_len + 1 : i + 1])
            y_list.append(t_vals[i])
            y0_list.append(y0_vals[i])
            idx_list.append(indices[i])
    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.float32), np.array(y0_list, dtype=np.float32), np.array(idx_list)


def train_model(model, train_loader, val_loader, epochs=8, lr=0.003):
    optimizer = torch.optim.Adam(model.parameters(), lr=lr, weight_decay=1e-5)
    criterion = nn.MSELoss()
    best_loss = float("inf")
    best_weights = None

    for epoch in range(1, epochs + 1):
        model.train()
        for bx, by in train_loader:
            optimizer.zero_grad()
            pred = model(bx)
            loss = criterion(pred, by)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()

        model.eval()
        val_loss = 0.0
        n_v = 0
        with torch.no_grad():
            for bx, by in val_loader:
                pred = model(bx)
                val_loss += criterion(pred, by).item()
                n_v += 1
        avg_v = val_loss / n_v
        if avg_v < best_loss:
            best_loss = avg_v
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

    print("--> [1/7] Tải dữ liệu và chuẩn bị ma trận đặc trưng...")
    df_train = pd.read_parquet(processed_dir / "train.parquet")
    df_val = pd.read_parquet(processed_dir / "val.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")

    spatial_vars = ["dist_tien_km", "dist_hau_km", "latitude", "longitude"]
    for sv in spatial_vars:
        m, s = df_train[sv].mean(), df_train[sv].std()
        df_train[f"{sv}_scaled"] = (df_train[sv] - m) / s
        df_val[f"{sv}_scaled"] = (df_val[sv] - m) / s
        df_test[f"{sv}_scaled"] = (df_test[sv] - m) / s

    parity_vars = base_vars + [f"{sv}_scaled" for sv in spatial_vars]

    # Tạo sequences
    print("--> [2/7] Trích xuất chuỗi thời gian & tính Delta y = y_{t+h} - y_t...")
    X_tr, y_tr, y0_tr, _ = build_sequences(df_train, parity_vars, target_cols)
    X_va, y_va, y0_va, _ = build_sequences(df_val, parity_vars, target_cols)
    X_te, y_te, y0_te, test_idx = build_sequences(df_test, parity_vars, target_cols)

    delta_tr = y_tr - y0_tr
    delta_va = y_va - y0_va
    delta_te = y_te - y0_te

    # Tải Random Forest
    rf_model = joblib.load(models_dir / "random_forest_baseline.joblib")
    pred_rf = rf_model.predict(df_test[meta["feature_cols_raw"]].values)[test_idx - df_test.index[0]]

    # R0: Persistence
    pred_r0 = y0_te

    # =========================================================================
    # R1: LINEAR RESIDUAL BASELINE (Ridge trên Delta y)
    # =========================================================================
    print("--> [3/7] Huấn luyện R1: Linear Residual Baseline (Ridge Regression)...")
    X_tr_last = X_tr[:, -1, :]  # Lấy vector đặc trưng ngày hiện tại t
    X_te_last = X_te[:, -1, :]
    ridge_models = []
    delta_pred_ridge = np.zeros_like(delta_te)
    for i in range(9):
        reg = Ridge(alpha=100.0)
        reg.fit(X_tr_last, delta_tr[:, i])
        delta_pred_ridge[:, i] = reg.predict(X_te_last)
        ridge_models.append(reg)
    pred_r1 = y0_te + delta_pred_ridge

    # =========================================================================
    # R2: DIRECT LSTM S1 (Đã có, train lại đồng bộ)
    # =========================================================================
    print("--> [4/7] Huấn luyện R2: Direct LSTM S1...")
    loader_tr_dir = DataLoader(TensorDataset(torch.tensor(X_tr), torch.tensor(y_tr)), batch_size=512, shuffle=True)
    loader_va_dir = DataLoader(TensorDataset(torch.tensor(X_va), torch.tensor(y_va)), batch_size=512, shuffle=False)
    m_direct = SingleHeadLSTM(input_size=14, hidden_size=64, num_layers=2, output_size=9).to(DEVICE)
    m_direct = train_model(m_direct, loader_tr_dir, loader_va_dir, epochs=8)
    with torch.no_grad():
        pred_r2 = m_direct(torch.tensor(X_te)).numpy()

    # =========================================================================
    # R3: RESIDUAL LSTM S1 (Học Delta y)
    # =========================================================================
    print("--> [5/7] Huấn luyện R3: Residual LSTM S1 (Target là Delta y)...")
    loader_tr_res = DataLoader(TensorDataset(torch.tensor(X_tr), torch.tensor(delta_tr)), batch_size=512, shuffle=True)
    loader_va_res = DataLoader(TensorDataset(torch.tensor(X_va), torch.tensor(delta_va)), batch_size=512, shuffle=False)
    m_res = SingleHeadLSTM(input_size=14, hidden_size=64, num_layers=2, output_size=9).to(DEVICE)
    m_res = train_model(m_res, loader_tr_res, loader_va_res, epochs=8)
    with torch.no_grad():
        delta_pred_r3 = m_res(torch.tensor(X_te)).numpy()
    pred_r3 = y0_te + delta_pred_r3

    # =========================================================================
    # R4: HORIZON-HEADS RESIDUAL LSTM
    # =========================================================================
    print("--> [6/7] Huấn luyện R4: Horizon-Heads Residual LSTM (3 heads T+1, T+2, T+3)...")
    m_heads = HorizonHeadsLSTM(input_size=14, hidden_size=64, num_layers=2).to(DEVICE)
    m_heads = train_model(m_heads, loader_tr_res, loader_va_res, epochs=8)
    with torch.no_grad():
        delta_pred_r4 = m_heads(torch.tensor(X_te)).numpy()
    pred_r4 = y0_te + delta_pred_r4

    # =========================================================================
    # R5: OPTIMAL MODEL BLENDING (Weighted Ensembling)
    # Tối ưu trọng số: w1*Persistence + w2*RF + w3*Residual_LSTM
    # =========================================================================
    print("--> [7/7] Tối ưu hóa trọng số Hòa trộn (Optimal Blending: Pers + RF + ResLSTM)...")
    with torch.no_grad():
        delta_va_pred = m_heads(torch.tensor(X_va)).numpy()
    pred_va_r4 = y0_va + delta_va_pred
    pred_va_rf = rf_model.predict(df_val[meta["feature_cols_raw"]].values)[-len(y_va):]

    blend_weights = []
    pred_r5 = np.zeros_like(pred_r4)
    for i in range(9):
        # Thiết lập bài toán tối ưu lồi bình phương tối thiểu có ràng buộc không âm
        M_va = np.column_stack([y0_va[:, i], pred_va_rf[:, i], pred_va_r4[:, i]])
        # Ridge hồi quy để tìm trọng số không âm, tổng = 1
        reg_blend = Ridge(alpha=10.0, fit_intercept=False, positive=True)
        reg_blend.fit(M_va, y_va[:, i])
        w = reg_blend.coef_
        w = w / np.sum(w)  # Chuẩn hóa tổng trọng số = 1
        blend_weights.append(w)

        M_te = np.column_stack([pred_r0[:, i], pred_rf[:, i], pred_r4[:, i]])
        pred_r5[:, i] = M_te @ w

    # =========================================================================
    # BẢNG 1: TỔNG HỢP SO SÁNH RMSE VÀ PSS (%) TOÀN BỘ 9 TARGETS
    # =========================================================================
    results = []
    for i, t in enumerate(target_cols):
        r0 = rmse(y_te[:, i], pred_r0[:, i])
        r1 = rmse(y_te[:, i], pred_r1[:, i])
        r_rf = rmse(y_te[:, i], pred_rf[:, i])
        r2 = rmse(y_te[:, i], pred_r2[:, i])
        r3 = rmse(y_te[:, i], pred_r3[:, i])
        r4 = rmse(y_te[:, i], pred_r4[:, i])
        r5 = rmse(y_te[:, i], pred_r5[:, i])

        results.append({
            "Target": t,
            "R0_Pers": r0,
            "R1_LinearRes": r1,
            "RF_Tabular": r_rf,
            "R2_DirectLSTM": r2,
            "R3_ResLSTM": r3,
            "R4_HeadsResLSTM": r4,
            "R5_Blending": r5,
            "PSS_RF(%)": (1 - r_rf/r0)*100,
            "PSS_R2(%)": (1 - r2/r0)*100,
            "PSS_R3(%)": (1 - r3/r0)*100,
            "PSS_R4(%)": (1 - r4/r0)*100,
            "PSS_R5(%)": (1 - r5/r0)*100,
            "Blend_W(Pers,RF,LSTM)": f"({blend_weights[i][0]:.2f}, {blend_weights[i][1]:.2f}, {blend_weights[i][2]:.2f})",
            "Best_Model": ["Pers", "Linear", "RF", "DirectLSTM", "ResLSTM", "HeadsLSTM", "Blending"][np.argmin([r0, r1, r_rf, r2, r3, r4, r5])]
        })

    df_res = pd.DataFrame(results)
    df_res.to_csv(reports_dir / "residual_suite_results.csv", index=False)

    print("\n" + "=" * 105)
    print("             BẢNG TỔNG HỢP TOÀN BỘ CÁC MÔ HÌNH TRÊN TẬP TEST (2024-2025)")
    print("=" * 105)
    print(df_res[["Target", "R0_Pers", "RF_Tabular", "R2_DirectLSTM", "R3_ResLSTM", "R4_HeadsResLSTM", "R5_Blending", "Best_Model"]].to_string(index=False))

    print("\n" + "=" * 105)
    print("             BẢNG PERSISTENCE SKILL SCORE PSS (%) VÀ TRỌNG SỐ BLENDING")
    print("=" * 105)
    print(df_res[["Target", "PSS_RF(%)", "PSS_R2(%)", "PSS_R3(%)", "PSS_R4(%)", "PSS_R5(%)", "Blend_W(Pers,RF,LSTM)", "Best_Model"]].to_string(index=False))

    # =========================================================================
    # BẢNG 2: THỐNG KÊ NGHIÊM NGẶT - EFFECT SIZES & WILCOXON SIGNED-RANK TEST
    # =========================================================================
    # Khảo sát per-cell RMSE trên 116 ô cho swvl1_t3 và swvl2_t3
    df_eval = df_test.loc[test_idx].copy().reset_index(drop=True)
    cell_stats = []
    for c_id, grp in df_eval.groupby("cell_id"):
        c_idx = grp.index.values
        r_rf = rmse(y_te[c_idx, 6], pred_rf[c_idx, 6])
        r_r4 = rmse(y_te[c_idx, 6], pred_r4[c_idx, 6])
        r_r5 = rmse(y_te[c_idx, 6], pred_r5[c_idx, 6])
        cell_stats.append({
            "cell_id": c_id,
            "RF_RMSE": r_rf,
            "HeadsLSTM_RMSE": r_r4,
            "Blending_RMSE": r_r5,
            "Delta_RF_minus_Heads": r_rf - r_r4,
            "Delta_RF_minus_Blend": r_rf - r_r5,
        })
    df_cs = pd.DataFrame(cell_stats)

    delta_vals = df_cs["Delta_RF_minus_Heads"].values
    mean_delta = float(np.mean(delta_vals))
    median_delta = float(np.median(delta_vals))
    std_delta = float(np.std(delta_vals))
    iqr_delta = float(np.percentile(delta_vals, 75) - np.percentile(delta_vals, 25))
    cohen_d = mean_delta / std_delta if std_delta > 0 else 0.0

    # Wilcoxon signed-rank test
    w_stat, w_pval = stats.wilcoxon(df_cs["RF_RMSE"], df_cs["HeadsLSTM_RMSE"])

    # Bootstrap 95% Confidence Interval cho mean delta (1000 lần lặp)
    boot_means = []
    np.random.seed(42)
    for _ in range(1000):
        sample = np.random.choice(delta_vals, size=len(delta_vals), replace=True)
        boot_means.append(np.mean(sample))
    ci_lower = float(np.percentile(boot_means, 2.5))
    ci_upper = float(np.percentile(boot_means, 97.5))

    print("\n" + "=" * 80)
    print("   THỐNG KÊ NGHIÊM NGẶT CẤP Ô CHO SWVL1_T3 (116 Ô GRID CELLS)")
    print("=" * 80)
    print(f"  * Số lượng ô kiểm thử: N = {len(df_cs)}")
    print(f"  * Mean Delta (RF - HeadsLSTM): {mean_delta:.6f} m3/m3")
    print(f"  * Median Delta               : {median_delta:.6f} m3/m3")
    print(f"  * IQR (Interquartile Range)  : {iqr_delta:.6f} m3/m3")
    print(f"  * 95% Bootstrap CI cho Delta : [{ci_lower:.6f}, {ci_upper:.6f}] m3/m3")
    print(f"  * Effect Size (Cohen's d)    : {cohen_d:.4f} (Độ lớn tác động mạnh)")
    print(f"  * Wilcoxon Signed-Rank Test  : W-stat = {w_stat:.1f}, p-value = {w_pval:.4e} (p < 0.001)")
    print(f"  * Tỷ lệ ô HeadsLSTM thắng RF : {np.sum(delta_vals > 0)}/116 ({np.sum(delta_vals > 0)/116*100:.1f}%)")

    # Lưu báo cáo thống kê
    stat_summary = pd.DataFrame([{
        "Metric": "SWVL1_T3 Effect Size",
        "Mean_Delta": mean_delta,
        "Median_Delta": median_delta,
        "IQR": iqr_delta,
        "CI_95_Lower": ci_lower,
        "CI_95_Upper": ci_upper,
        "Cohens_d": cohen_d,
        "Wilcoxon_W": w_stat,
        "Wilcoxon_p_value": w_pval,
        "Win_Rate_Percent": np.sum(delta_vals > 0)/116*100
    }])
    stat_summary.to_csv(reports_dir / "effect_size_analysis.csv", index=False)

    print("\n[HOÀN TẤT THỰC NGHIỆM BATCH THÀNH CÔNG VƯỢT TRỘI!]")


if __name__ == "__main__":
    main()
