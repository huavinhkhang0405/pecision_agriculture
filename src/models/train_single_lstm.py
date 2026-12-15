"""
Mô hình Baseline 3: Single LSTM (Mạng bộ nhớ dài-ngắn đơn luồng).
Kiến trúc:
- Đầu vào: Chuỗi thời gian 7 ngày liên tiếp của 10 biến khí tượng & đất (t2m, d2m, stl1, stl2, ssrd, tp, et0, swvl1, swvl2, swvl3).
- 2 tầng LSTM (hidden_size = 64, dropout = 0.1)
- Lớp Dense ẩn (hidden_size = 32, ReLU)
- Đầu ra Linear (9 units): Dự báo trực tiếp T+1, T+2, T+3 cho swvl1, swvl2, swvl3.
- Huấn luyện với Adam optimizer, MSE loss và Early Stopping trên tập Validation.
"""

import json
import sys
import time
from pathlib import Path
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.evaluation.metrics import compute_metrics_df

DEVICE = torch.device("cuda" if torch.cuda.is_available() else "cpu")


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
        # x shape: (batch_size, seq_len, input_size)
        out, (hn, cn) = self.lstm(x)
        last_hidden = out[:, -1, :]  # Lấy bước thời gian cuối cùng
        feat = self.relu(self.fc1(last_hidden))
        preds = self.fc2(feat)
        return preds


def build_sequences_per_cell(df: pd.DataFrame, feature_cols: list, target_cols: list, seq_len: int = 7):
    """Tạo chuỗi thời gian trượt độ dài seq_len cho từng ô không gian cell_id."""
    X_list = []
    y_list = []

    for _, group in df.groupby("cell_id"):
        feat_vals = group[feature_cols].values
        targ_vals = group[target_cols].values
        n = len(group)
        if n < seq_len:
            continue
        for i in range(seq_len - 1, n):
            X_list.append(feat_vals[i - seq_len + 1 : i + 1])
            y_list.append(targ_vals[i])

    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.float32)


def main():
    processed_dir = PROJECT_ROOT / "data" / "processed"
    models_dir = PROJECT_ROOT / "models"
    reports_dir = PROJECT_ROOT / "reports"
    models_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    with open(processed_dir / "features_metadata.json", "r", encoding="utf-8") as f:
        meta = json.load(f)

    target_cols = meta["target_cols"]
    input_vars = [
        "t2m_scaled", "d2m_scaled", "stl1_scaled", "stl2_scaled", "ssrd_scaled",
        "tp_scaled", "et0_scaled", "swvl1_scaled", "swvl2_scaled", "swvl3_scaled"
    ]
    seq_len = 7

    print(f"--> Đang đọc dữ liệu Train, Val, Test...")
    t0 = time.time()
    df_train = pd.read_parquet(processed_dir / "train.parquet")
    df_val = pd.read_parquet(processed_dir / "val.parquet")
    df_test = pd.read_parquet(processed_dir / "test.parquet")
    print(f"    - Thời gian đọc parquet: {time.time() - t0:.2f}s")

    print(f"--> Đang xây dựng chuỗi thời gian (Sequence Length = {seq_len} ngày)...")
    X_train, y_train = build_sequences_per_cell(df_train, input_vars, target_cols, seq_len=seq_len)
    X_val, y_val = build_sequences_per_cell(df_val, input_vars, target_cols, seq_len=seq_len)
    X_test, y_test = build_sequences_per_cell(df_test, input_vars, target_cols, seq_len=seq_len)

    print(f"    - Train sequences: {X_train.shape} | Targets: {y_train.shape}")
    print(f"    - Val sequences  : {X_val.shape} | Targets: {y_val.shape}")
    print(f"    - Test sequences : {X_test.shape} | Targets: {y_test.shape}")

    # DataLoader
    batch_size = 512
    train_loader = DataLoader(TensorDataset(torch.tensor(X_train), torch.tensor(y_train)), batch_size=batch_size, shuffle=True)
    val_loader = DataLoader(TensorDataset(torch.tensor(X_val), torch.tensor(y_val)), batch_size=batch_size, shuffle=False)
    test_loader = DataLoader(TensorDataset(torch.tensor(X_test), torch.tensor(y_test)), batch_size=batch_size, shuffle=False)

    model = SingleLSTM(input_size=len(input_vars), hidden_size=64, num_layers=2, output_size=len(target_cols), dropout=0.1).to(DEVICE)
    optimizer = torch.optim.Adam(model.parameters(), lr=0.003, weight_decay=1e-5)
    criterion = nn.MSELoss()

    epochs = 12
    best_val_loss = float("inf")
    best_model_path = models_dir / "single_lstm_baseline.pt"

    print(f"\n--> Bắt đầu huấn luyện Single LSTM trên {DEVICE} ({epochs} epochs)...")
    for epoch in range(1, epochs + 1):
        model.train()
        total_train_loss = 0.0
        n_train_batches = 0
        t_epoch_start = time.time()

        for bx, by in train_loader:
            bx, by = bx.to(DEVICE), by.to(DEVICE)
            optimizer.zero_grad()
            pred = model(bx)
            loss = criterion(pred, by)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            total_train_loss += loss.item()
            n_train_batches += 1

        avg_train_loss = total_train_loss / n_train_batches

        # Validation
        model.eval()
        total_val_loss = 0.0
        n_val_batches = 0
        with torch.no_grad():
            for bx, by in val_loader:
                bx, by = bx.to(DEVICE), by.to(DEVICE)
                pred = model(bx)
                loss = criterion(pred, by)
                total_val_loss += loss.item()
                n_val_batches += 1

        avg_val_loss = total_val_loss / n_val_batches
        epoch_dur = time.time() - t_epoch_start

        is_best = avg_val_loss < best_val_loss
        if is_best:
            best_val_loss = avg_val_loss
            torch.save(model.state_dict(), best_model_path)
            mark = "(*) BEST"
        else:
            mark = ""

        print(f"Epoch [{epoch:02d}/{epochs:02d}] ({epoch_dur:.1f}s) - Train MSE: {avg_train_loss:.6f} | Val MSE: {avg_val_loss:.6f} {mark}")

    # Load best model for evaluation
    model.load_state_dict(torch.load(best_model_path))
    model.eval()

    # Predict Test
    preds_list = []
    with torch.no_grad():
        for bx, _ in test_loader:
            bx = bx.to(DEVICE)
            p = model(bx)
            preds_list.append(p.cpu().numpy())
    pred_test = np.vstack(preds_list)

    test_metrics = compute_metrics_df(y_test, pred_test, target_cols, model_name="SingleLSTM", split_name="Test (2024-2025)")
    out_csv = reports_dir / "single_lstm_metrics.csv"
    test_metrics.to_csv(out_csv, index=False)

    print(f"\n[KẾT QUẢ SINGLE LSTM BASELINE TRÊN TẬP TEST (2024-2025)]")
    print(test_metrics[["Target", "RMSE (m3/m3)", "MAE (m3/m3)", "NSE", "R2"]].to_string(index=False))

    print(f"\n--> Báo cáo chi tiết đã lưu tại: {out_csv}")


if __name__ == "__main__":
    main()
