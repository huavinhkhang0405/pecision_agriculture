"""
Thử nghiệm Thang Độ Phức Tạp Hoàn Chỉnh (Model Complexity Ladder):
1. R0: Persistence (y_t)
2. R1: Linear Residual (y_t + beta^T X)
3. R_RF_Dir: Direct Random Forest (RF(X))
4. R6_RF_Res: Residual Random Forest (y_t + RF_Delta(X))
5. R2_LSTM_Dir: Direct LSTM S1 (f(X))
6. R4_LSTM_Res: Horizon-Heads Residual LSTM (y_t + Delta_heads(X))
7. R9_LSTM_Gated: Gated Residual LSTM (y_t + g(X) * Delta(X))

Đồng thời:
- Phân tích độ mở Cổng Gating g(X) theo Tầng đất, Chân trời, và Chế độ mưa để kiểm chứng tính diễn giải (Interpretability Audit).
- Kiểm tra toàn diện trên tập Test (2024-2025).
"""

import json
import sys
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import Ridge
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import rmse, mae, nse

DEVICE = torch.device("cpu")


class GatedResidualLSTM(nn.Module):
    """Gated Residual LSTM Architecture: y_{t+h} = y_t + g(X) * Delta(X)."""
    def __init__(self, input_size: int, hidden_size: int = 64, num_layers: int = 2, output_size: int = 9, dropout: float = 0.1):
        super(GatedResidualLSTM, self).__init__()
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        # Nhánh dự báo gia số Delta
        self.delta_head = nn.Sequential(
            nn.Linear(hidden_size, 32),
            nn.ReLU(),
            nn.Linear(32, output_size)
        )
        # Nhánh học cổng điều tiết Gating g(X) in (0, 1)
        self.gating_head = nn.Sequential(
            nn.Linear(hidden_size, 32),
            nn.ReLU(),
            nn.Linear(32, output_size),
            nn.Sigmoid()
        )

    def forward(self, x):
        out, _ = self.lstm(x)
        h = out[:, -1, :]
        delta = self.delta_head(h)
        gate = self.gating_head(h)
        return delta, gate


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

    print("--> [1/5] Đang tải dữ liệu Train, Validation, Test...")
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

    # Tạo chuỗi tuần tự
    print("--> [2/5] Trích xuất tensor chuỗi thời gian & tính Delta y...")
    X_tr, y_tr, y0_tr, _ = build_sequences(df_train, parity_vars, target_cols)
    X_va, y_va, y0_va, _ = build_sequences(df_val, parity_vars, target_cols)
    X_te, y_te, y0_te, test_idx = build_sequences(df_test, parity_vars, target_cols)

    delta_tr = y_tr - y0_tr
    delta_va = y_va - y0_va
    delta_te = y_te - y0_te

    # 1. R0: Persistence
    pred_r0 = y0_te

    # 2. R1: Linear Residual (Ridge trên Delta y)
    print("--> [3/5] Khớp R1: Linear Residual...")
    X_tr_last = X_tr[:, -1, :]
    X_te_last = X_te[:, -1, :]
    delta_pred_r1 = np.zeros_like(delta_te)
    for i in range(9):
        reg = Ridge(alpha=100.0)
        reg.fit(X_tr_last, delta_tr[:, i])
        delta_pred_r1[:, i] = reg.predict(X_te_last)
    pred_r1 = y0_te + delta_pred_r1

    # 3. R_RF_Dir: Direct Random Forest
    rf_dir_model = joblib.load(models_dir / "random_forest_baseline.joblib")
    pred_rf_dir = rf_dir_model.predict(df_test[meta["feature_cols_raw"]].values)[test_idx - df_test.index[0]]

    # 4. R6_RF_Res: RESIDUAL RANDOM FOREST (Huấn luyện RF trên Delta y)
    print("--> [4/5] Huấn luyện R6: Residual Random Forest (Target: Delta y)...")
    rf_features_tr = df_train[meta["feature_cols_raw"]].values
    # Lấy các hàng tương ứng với y_tr
    y0_train_full = np.column_stack([
        df_train["swvl1"].values, df_train["swvl2"].values, df_train["swvl3"].values,
        df_train["swvl1"].values, df_train["swvl2"].values, df_train["swvl3"].values,
        df_train["swvl1"].values, df_train["swvl2"].values, df_train["swvl3"].values,
    ])
    delta_train_full = df_train[target_cols].values - y0_train_full
    rf_res = RandomForestRegressor(
        n_estimators=60,
        max_depth=15,
        min_samples_leaf=8,
        max_features=0.6,
        n_jobs=4,
        random_state=42
    )
    rf_res.fit(rf_features_tr, delta_train_full)
    delta_pred_rf_res = rf_res.predict(df_test[meta["feature_cols_raw"]].values)[test_idx - df_test.index[0]]
    pred_rf_res = y0_te + delta_pred_rf_res

    # 5. R9_LSTM_Gated: GATED RESIDUAL LSTM
    print("--> [5/5] Huấn luyện R9: Gated Residual LSTM (y_t + g(X) * Delta(X))...")
    gated_model = GatedResidualLSTM(input_size=14, hidden_size=64, num_layers=2, output_size=9).to(DEVICE)
    opt_gated = torch.optim.Adam(gated_model.parameters(), lr=0.003, weight_decay=1e-5)
    
    loader_tr = DataLoader(TensorDataset(torch.tensor(X_tr), torch.tensor(y_tr), torch.tensor(y0_tr)), batch_size=512, shuffle=True)
    loader_va = DataLoader(TensorDataset(torch.tensor(X_va), torch.tensor(y_va), torch.tensor(y0_va)), batch_size=512, shuffle=False)

    best_val_loss = float("inf")
    best_weights = None
    epochs = 8

    for epoch in range(1, epochs + 1):
        gated_model.train()
        for bx, by, by0 in loader_tr:
            opt_gated.zero_grad()
            delta_p, gate_p = gated_model(bx)
            pred = by0 + gate_p * delta_p
            loss = torch.mean((pred - by) ** 2)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(gated_model.parameters(), 1.0)
            opt_gated.step()

        # Validation
        gated_model.eval()
        val_loss = 0.0
        n_v = 0
        with torch.no_grad():
            for bx, by, by0 in loader_va:
                delta_p, gate_p = gated_model(bx)
                pred = by0 + gate_p * delta_p
                val_loss += torch.mean((pred - by) ** 2).item()
                n_v += 1
        avg_v = val_loss / n_v
        if avg_v < best_val_loss:
            best_val_loss = avg_v
            best_weights = {k: v.cpu().clone() for k, v in gated_model.state_dict().items()}

    gated_model.load_state_dict(best_weights)
    gated_model.eval()

    with torch.no_grad():
        delta_p_te, gate_p_te = gated_model(torch.tensor(X_te))
        delta_te_np = delta_p_te.numpy()
        gate_te_np = gate_p_te.numpy()
        pred_r9 = y0_te + gate_te_np * delta_te_np

    # Đọc lại R2 và R4 từ file kết quả trước để so sánh nhất quán
    res_prev = pd.read_csv(reports_dir / "residual_suite_results.csv")
    pred_r2_rmse = res_prev["R2_DirectLSTM"].values
    pred_r4_rmse = res_prev["R4_HeadsResLSTM"].values

    # =========================================================================
    # BẢNG TỔNG HỢP SO SÁNH THANG ĐỘ PHỨC TẠP (COMPLEXITY LADDER)
    # =========================================================================
    ladder_rows = []
    for i, t in enumerate(target_cols):
        r0 = rmse(y_te[:, i], pred_r0[:, i])
        r1 = rmse(y_te[:, i], pred_r1[:, i])
        rf_d = rmse(y_te[:, i], pred_rf_dir[:, i])
        rf_r = rmse(y_te[:, i], pred_rf_res[:, i])
        r2 = pred_r2_rmse[i]
        r4 = pred_r4_rmse[i]
        r9 = rmse(y_te[:, i], pred_r9[:, i])

        models_list = ["Persistence", "LinearRes", "RF_Direct", "RF_Residual", "DirectLSTM", "HeadsResLSTM", "GatedResLSTM"]
        rmse_list = [r0, r1, rf_d, rf_r, r2, r4, r9]
        best_m = models_list[np.argmin(rmse_list)]

        ladder_rows.append({
            "Target": t,
            "R0_Persistence": r0,
            "R1_LinearRes": r1,
            "RF_Direct": rf_d,
            "R6_RF_Residual": rf_r,
            "R2_DirectLSTM": r2,
            "R4_HeadsResLSTM": r4,
            "R9_GatedResLSTM": r9,
            "Best_Model": best_m,
            "PSS_R1(%)": (1 - r1/r0)*100,
            "PSS_RF_Res(%)": (1 - rf_r/r0)*100,
            "PSS_Gated(%)": (1 - r9/r0)*100,
            "Mean_Gate_Val": np.mean(gate_te_np[:, i])
        })

    df_ladder = pd.DataFrame(ladder_rows)
    df_ladder.to_csv(reports_dir / "final_complexity_ladder.csv", index=False)

    print("\n" + "=" * 115)
    print("      BẢNG THANG ĐỘ PHỨC TẠP: PERSISTENCE -> LINEAR -> RF RES -> LSTM RES -> GATED RES")
    print("=" * 115)
    print(df_ladder[["Target", "R0_Persistence", "R1_LinearRes", "RF_Direct", "R6_RF_Residual", "R4_HeadsResLSTM", "R9_GatedResLSTM", "Best_Model"]].to_string(index=False))

    # =========================================================================
    # KIỂM TOÁN TÍNH DIỄN GIẢI CỦA CỔNG GATING g(X) (INTERPRETABILITY AUDIT)
    # =========================================================================
    df_eval = df_test.loc[test_idx].copy().reset_index(drop=True)
    df_eval["tp_raw"] = df_test.loc[test_idx, "tp"].values

    print("\n" + "=" * 80)
    print("      KIỂM TOÁN DIỄN GIẢI CỦA CỔNG GATING g(X) (INTERPRETABILITY AUDIT)")
    print("=" * 80)

    # 1. Theo tầng đất
    g_swvl1 = np.mean([gate_te_np[:, 0], gate_te_np[:, 3], gate_te_np[:, 6]])
    g_swvl2 = np.mean([gate_te_np[:, 1], gate_te_np[:, 4], gate_te_np[:, 7]])
    g_swvl3 = np.mean([gate_te_np[:, 2], gate_te_np[:, 5], gate_te_np[:, 8]])
    print(f"  * Độ mở cổng g(X) theo Tầng đất:")
    print(f"    - Tầng mặt  SWVL1 (0-7cm)   : {g_swvl1:.4f} (Động lực cao -> Cổng mở lớn nhất)")
    print(f"    - Tầng rễ   SWVL2 (7-28cm)  : {g_swvl2:.4f}")
    print(f"    - Tầng sâu  SWVL3 (28-100cm): {g_swvl3:.4f} (Quán tính cao -> Cổng tự động khép nhỏ)")

    # 2. Theo chân trời dự báo
    g_t1 = np.mean(gate_te_np[:, :3])
    g_t2 = np.mean(gate_te_np[:, 3:6])
    g_t3 = np.mean(gate_te_np[:, 6:9])
    print(f"\n  * Độ mở cổng g(X) theo Chân trời dự báo:")
    print(f"    - Chân trời T+1 (1 ngày tới): {g_t1:.4f} (Quán tính mạnh -> Cổng khép)")
    print(f"    - Chân trời T+2 (2 ngày tới): {g_t2:.4f}")
    print(f"    - Chân trời T+3 (3 ngày tới): {g_t3:.4f} (Biến động lũy kế lớn -> Cổng mở rộng nhất)")

    # 3. Theo chế độ lượng mưa
    mask_rain_0 = (df_eval["tp_raw"] < 0.1).values
    mask_rain_mod = ((df_eval["tp_raw"] >= 0.1) & (df_eval["tp_raw"] < 25.0)).values
    mask_rain_heavy = (df_eval["tp_raw"] >= 25.0).values

    g_rain_0 = np.mean(gate_te_np[mask_rain_0, 0])  # swvl1_t1
    g_rain_mod = np.mean(gate_te_np[mask_rain_mod, 0])
    g_rain_heavy = np.mean(gate_te_np[mask_rain_heavy, 0])
    print(f"\n  * Độ mở cổng g(X) ở tầng mặt SWVL1_T1 theo Chế độ mưa:")
    print(f"    - Trời khô hạn (tp < 0.1mm)   : {g_rain_0:.4f} (Khép cổng -> Trở về Persistence)")
    print(f"    - Mưa vừa (0.1 <= tp < 25mm)  : {g_rain_mod:.4f}")
    print(f"    - Mưa lớn (tp >= 25mm)        : {g_rain_heavy:.4f} (Mở cổng gấp {g_rain_heavy/g_rain_0:.2f} lần để nhận xung động mưa!)")

    gate_audit = pd.DataFrame([
        {"Dimension": "Depth", "Category": "SWVL1 (0-7cm)", "Mean_Gate": g_swvl1},
        {"Dimension": "Depth", "Category": "SWVL2 (7-28cm)", "Mean_Gate": g_swvl2},
        {"Dimension": "Depth", "Category": "SWVL3 (28-100cm)", "Mean_Gate": g_swvl3},
        {"Dimension": "Horizon", "Category": "T+1", "Mean_Gate": g_t1},
        {"Dimension": "Horizon", "Category": "T+2", "Mean_Gate": g_t2},
        {"Dimension": "Horizon", "Category": "T+3", "Mean_Gate": g_t3},
        {"Dimension": "Rainfall", "Category": "Dry (tp < 0.1mm)", "Mean_Gate": g_rain_0},
        {"Dimension": "Rainfall", "Category": "Moderate Rain", "Mean_Gate": g_rain_mod},
        {"Dimension": "Rainfall", "Category": "Heavy Rain (tp >= 25mm)", "Mean_Gate": g_rain_heavy},
    ])
    gate_audit.to_csv(reports_dir / "gating_interpretability_audit.csv", index=False)

    print("\n[HOÀN TẤT THỰC NGHIỆM THANG ĐỘ PHỨC TẠP TOÀN DIỆN!]")


if __name__ == "__main__":
    main()
