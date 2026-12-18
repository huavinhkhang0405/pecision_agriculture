"""
Evaluation Metrics cho V4.0 Batch ML (An Giang - Đồng Tháp).

Kế thừa trực tiếp từ `src/evaluation/metrics.py` (V1-V3):
- RMSE, MAE, NSE, R2 Score
- E_wb (Water Balance Violation Error tính bằng mm)
- compute_metrics_df
"""

from typing import Any

import numpy as np
import pandas as pd


def rmse(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính Root Mean Squared Error (m3/m3)."""
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    return float(np.sqrt(np.mean((y_t - y_p) ** 2)))


def mae(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính Mean Absolute Error (m3/m3)."""
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    return float(np.mean(np.abs(y_t - y_p)))


def nse(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """
    Tính Nash-Sutcliffe Efficiency (NSE).

    NSE = 1 - sum((y_true - y_pred)^2) / sum((y_true - mean(y_true))^2)
    """
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    denom = np.sum((y_t - np.mean(y_t)) ** 2)
    if denom == 0.0:
        return float("-inf")
    numer = np.sum((y_t - y_p) ** 2)
    return float(1.0 - (numer / denom))


def r2_score(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Tính hệ số xác định R2."""
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    denom = np.sum((y_t - np.mean(y_t)) ** 2)
    if denom == 0.0:
        return 0.0
    numer = np.sum((y_t - y_p) ** 2)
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
    s_pred = 1000.0 * (
        0.07 * np.asarray(swvl1_pred, dtype=np.float64)
        + 0.21 * np.asarray(swvl2_pred, dtype=np.float64)
        + 0.72 * np.asarray(swvl3_pred, dtype=np.float64)
    )
    s_t0 = 1000.0 * (
        0.07 * np.asarray(swvl1_t0, dtype=np.float64)
        + 0.21 * np.asarray(swvl2_t0, dtype=np.float64)
        + 0.72 * np.asarray(swvl3_t0, dtype=np.float64)
    )
    delta_s = s_pred - s_t0
    flux = np.asarray(precip_h, dtype=np.float64) - np.asarray(et0_h, dtype=np.float64)
    return float(np.mean(np.abs(delta_s - flux)))


def compute_metrics_df(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    target_names: list[str],
    model_name: str = "Model",
    split_name: str = "Test",
) -> pd.DataFrame:
    """Tính toán bảng thống kê chi tiết cho tất cả các biến mục tiêu."""
    y_true_arr = np.asarray(y_true, dtype=np.float64)
    y_pred_arr = np.asarray(y_pred, dtype=np.float64)

    rows = []
    num_targets = y_true_arr.shape[1] if y_true_arr.ndim > 1 else 1

    if num_targets == 1:
        y_t = y_true_arr.ravel()
        y_p = y_pred_arr.ravel()
        t_name = target_names[0] if target_names else "target"
        rows.append(
            {
                "Model": model_name,
                "Split": split_name,
                "Target": t_name,
                "RMSE (m3/m3)": rmse(y_t, y_p),
                "MAE (m3/m3)": mae(y_t, y_p),
                "NSE": nse(y_t, y_p),
                "R2": r2_score(y_t, y_p),
            }
        )
    else:
        for i in range(num_targets):
            t_name = target_names[i]
            y_t = y_true_arr[:, i]
            y_p = y_pred_arr[:, i]
            rows.append(
                {
                    "Model": model_name,
                    "Split": split_name,
                    "Target": t_name,
                    "RMSE (m3/m3)": rmse(y_t, y_p),
                    "MAE (m3/m3)": mae(y_t, y_p),
                    "NSE": nse(y_t, y_p),
                    "R2": r2_score(y_t, y_p),
                }
            )

    return pd.DataFrame(rows)


def skill_score(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    y_ref: np.ndarray,
) -> float:
    """
    Compute Skill Score relative to a reference forecast (e.g., Persistence).

    SS = 1 - MSE(y_true, y_pred) / MSE(y_true, y_ref).
    """
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    y_r = np.asarray(y_ref, dtype=np.float64)

    mse_model = float(np.mean((y_t - y_p) ** 2))
    mse_ref = float(np.mean((y_t - y_r) ** 2))
    if mse_ref == 0.0:
        return 0.0 if mse_model == 0.0 else float("-inf")
    return float(1.0 - (mse_model / mse_ref))


def classify_moisture_bucket(
    theta: float,
    mad: float = 0.28,
    fc: float = 0.38,
) -> str:
    """Classify volumetric soil moisture (m3/m3) into agronomic buckets."""
    if theta < mad:
        return "DEFICIT"
    if theta < fc:
        return "SUFFICIENT"
    return "SURPLUS"


def compute_class_distribution(
    values: np.ndarray,
    mad: float = 0.28,
    fc: float = 0.38,
    max_skew_pct: float = 70.0,
) -> dict[str, Any]:
    """Compute agronomic class counts, percentages, and skew check (<= max_skew_pct)."""
    arr = np.asarray(values, dtype=np.float64).ravel()
    total = int(arr.size)
    if total == 0:
        raise ValueError("Cannot compute class distribution on an empty array.")

    deficit = int(np.sum(arr < mad))
    sufficient = int(np.sum((arr >= mad) & (arr < fc)))
    surplus = int(np.sum(arr >= fc))

    counts = {
        "DEFICIT": deficit,
        "SUFFICIENT": sufficient,
        "SURPLUS": surplus,
    }
    percentages = {
        label: round((count / total) * 100.0, 2)
        for label, count in counts.items()
    }
    max_class_pct = max(percentages.values())
    return {
        "total": total,
        "thresholds": {"mad": float(mad), "fc": float(fc)},
        "counts": counts,
        "percentages": percentages,
        "max_class_pct": round(max_class_pct, 2),
        "skew_ok": bool(max_class_pct <= max_skew_pct),
    }


def compute_quantile_distribution(
    values: np.ndarray,
    q33: float,
    q67: float,
    max_skew_pct: float = 70.0,
) -> dict[str, Any]:
    """Compute tertile distribution (DRY / NORMAL / WET) using calibrated cutoffs."""
    arr = np.asarray(values, dtype=np.float64).ravel()
    total = int(arr.size)
    if total == 0:
        raise ValueError("Cannot compute quantile distribution on an empty array.")

    dry = int(np.sum(arr < q33))
    normal = int(np.sum((arr >= q33) & (arr < q67)))
    wet = int(np.sum(arr >= q67))

    counts = {"DRY": dry, "NORMAL": normal, "WET": wet}
    percentages = {
        label: round((count / total) * 100.0, 2)
        for label, count in counts.items()
    }
    max_bucket_pct = max(percentages.values())
    return {
        "total": total,
        "cutoffs": {"q33": round(float(q33), 6), "q67": round(float(q67), 6)},
        "counts": counts,
        "percentages": percentages,
        "max_bucket_pct": round(max_bucket_pct, 2),
        "skew_ok": bool(max_bucket_pct <= max_skew_pct),
    }

