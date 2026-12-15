"""
Module Evaluation Metrics cho Dự Báo Độ Ẩm Đất ĐBSCL.
Bao gồm:
- RMSE (Root Mean Squared Error)
- MAE (Mean Absolute Error)
- NSE (Nash-Sutcliffe Efficiency)
- R2 Score (Hệ số xác định)
- E_wb (Water Balance Violation Error tính bằng mm)
"""

import numpy as np
import pandas as pd


def rmse(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính Root Mean Squared Error (m3/m3)."""
    return float(np.sqrt(np.mean((y_true - y_pred) ** 2)))


def mae(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính Mean Absolute Error (m3/m3)."""
    return float(np.mean(np.abs(y_true - y_pred)))


def nse(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """
    Tính Nash-Sutcliffe Efficiency (NSE).
    NSE = 1 - sum((y_true - y_pred)^2) / sum((y_true - mean(y_true))^2)
    - NSE >= 0.70: Mô hình rất tốt (Good)
    - 0.50 <= NSE < 0.70: Chấp nhận được (Satisfactory)
    - NSE < 0.50: Kém (Unsatisfactory)
    """
    denom = np.sum((y_true - np.mean(y_true)) ** 2)
    if denom == 0.0:
        return float("-inf")
    numer = np.sum((y_true - y_pred) ** 2)
    return float(1.0 - (numer / denom))


def r2_score(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính hệ số xác định R2."""
    denom = np.sum((y_true - np.mean(y_true)) ** 2)
    if denom == 0.0:
        return 0.0
    numer = np.sum((y_true - y_pred) ** 2)
    return float(1.0 - (numer / denom))


def water_balance_residual(
    swvl1_pred: np.ndarray,
    swvl2_pred: np.ndarray,
    swvl3_pred: np.ndarray,
    swvl1_t0: np.ndarray,
    swvl2_t0: np.ndarray,
    swvl3_t0: np.ndarray,
    precip_h: np.ndarray,
    et0_h: np.ndarray,
) -> float:
    """
    Tính sai số cân bằng nước trung bình E_wb (mm).
    S = 1000 * (0.07*swvl1 + 0.21*swvl2 + 0.72*swvl3)  (mm)
    Delta S = S_pred - S_t0
    Atmospheric Flux = P_h - ET0_h
    Residual = |Delta S - Atmospheric Flux|
    """
    s_pred = 1000.0 * (0.07 * swvl1_pred + 0.21 * swvl2_pred + 0.72 * swvl3_pred)
    s_t0 = 1000.0 * (0.07 * swvl1_t0 + 0.21 * swvl2_t0 + 0.72 * swvl3_t0)
    delta_s = s_pred - s_t0
    flux = precip_h - et0_h
    return float(np.mean(np.abs(delta_s - flux)))


def compute_metrics_df(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    target_names: list,
    model_name: str = "Model",
    split_name: str = "Test",
) -> pd.DataFrame:
    """Tính toán bảng thống kê chi tiết cho tất cả các biến mục tiêu."""
    rows = []
    num_targets = y_true.shape[1] if len(y_true.shape) > 1 else 1

    if num_targets == 1:
        y_t = y_true.ravel()
        y_p = y_pred.ravel()
        t_name = target_names[0] if target_names else "target"
        rows.append({
            "Model": model_name,
            "Split": split_name,
            "Target": t_name,
            "RMSE (m3/m3)": rmse(y_t, y_p),
            "MAE (m3/m3)": mae(y_t, y_p),
            "NSE": nse(y_t, y_p),
            "R2": r2_score(y_t, y_p),
        })
    else:
        for i in range(num_targets):
            t_name = target_names[i]
            y_t = y_true[:, i]
            y_p = y_pred[:, i]
            rows.append({
                "Model": model_name,
                "Split": split_name,
                "Target": t_name,
                "RMSE (m3/m3)": rmse(y_t, y_p),
                "MAE (m3/m3)": mae(y_t, y_p),
                "NSE": nse(y_t, y_p),
                "R2": r2_score(y_t, y_p),
            })

    df_res = pd.DataFrame(rows)
    return df_res
