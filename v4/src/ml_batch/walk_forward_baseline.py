"""
Khung đánh giá ML Walk-Forward Baseline (Persistence vs. Ridge) cho V4.0 Batch ML.

Kế thừa và tái sử dụng:
- `era5_angiang_loader.load_era5_split` (nạp Parquet An Giang - Đồng Tháp 2018-2025).
- `fao56_et0.calculate_fao56_et0` (tính ET0 nếu thiếu cột `et0`).
- `metrics.{compute_metrics_df, water_balance_residual}` (RMSE, MAE, NSE, R2, E_wb).

Lưu ý tương thích CI:
- Ưu tiên dùng `sklearn.linear_model.Ridge` (khi chạy trong `Dockerfile.ml` / local).
- Tự động fallback sang `_NumpyRidge` (giải hệ chuẩn Ridge tương đương toán học)
  nếu môi trường CI nhẹ không cài `scikit-learn`.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from typing import Any, Optional, Sequence

import numpy as np
import pandas as pd

from src.ml_batch.era5_angiang_loader import load_era5_split
from src.ml_batch.fao56_et0 import calculate_fao56_et0
from src.ml_batch.metrics import compute_metrics_df, water_balance_residual

UTC_PLUS_7 = timezone(timedelta(hours=7))
FEATURE_COLUMNS: tuple[str, ...] = (
    "t2m",
    "d2m",
    "ssrd",
    "tp",
    "et0",
    "swvl1",
    "swvl2",
    "swvl3",
)
TARGET_LAYERS: tuple[str, ...] = ("swvl1", "swvl2", "swvl3")


class _NumpyRidge:
    """Bộ hồi quy Ridge thuần NumPy (khớp toán học với sklearn.linear_model.Ridge)."""

    def __init__(self, alpha: float = 1.0) -> None:
        self.alpha = float(alpha)
        self.coef_: Optional[np.ndarray] = None
        self.intercept_: Optional[np.ndarray] = None

    def fit(self, x: np.ndarray, y: np.ndarray) -> "_NumpyRidge":
        x_arr = np.asarray(x, dtype=np.float64)
        y_arr = np.asarray(y, dtype=np.float64)
        squeeze_y = y_arr.ndim == 1
        if squeeze_y:
            y_arr = y_arr[:, None]

        x_mean = np.mean(x_arr, axis=0)
        y_mean = np.mean(y_arr, axis=0)
        x_centered = x_arr - x_mean
        y_centered = y_arr - y_mean

        gram = x_centered.T @ x_centered
        reg = self.alpha * np.eye(x_arr.shape[1], dtype=np.float64)
        weights = np.linalg.solve(gram + reg, x_centered.T @ y_centered)

        # Transpose coef_ to match sklearn shape (n_targets, n_features) or (n_features,)
        if squeeze_y:
            self.coef_ = weights[:, 0]
            self.intercept_ = float(y_mean[0] - x_mean @ self.coef_)
        else:
            self.coef_ = weights.T
            self.intercept_ = y_mean - x_mean @ weights
        return self

    def predict(self, x: np.ndarray) -> np.ndarray:
        if self.coef_ is None or self.intercept_ is None:
            raise RuntimeError("Model must be fitted before calling predict().")
        x_arr = np.asarray(x, dtype=np.float64)
        if self.coef_.ndim == 1:
            return x_arr @ self.coef_ + self.intercept_
        return x_arr @ self.coef_.T + self.intercept_


def create_ridge_regressor(alpha: float = 1.0) -> Any:
    """Tạo Ridge regressor từ scikit-learn nếu có sẵn, ngược lại dùng _NumpyRidge."""
    try:
        from sklearn.linear_model import Ridge

        return Ridge(alpha=alpha, fit_intercept=True)
    except ImportError:
        return _NumpyRidge(alpha=alpha)


@dataclass
class WalkForwardResult:
    """Kết quả tổng hợp từ đánh giá Walk-Forward Persistence vs. Ridge."""

    horizon: int
    n_splits: int
    fold_metrics_df: pd.DataFrame
    summary_df: pd.DataFrame
    fold_boundaries: list[tuple[Any, Any, Any]]
    latest_cell_forecasts: dict[str, float]


def build_synthetic_era5_df(
    n_cells: int = 42,
    n_days: int = 90,
    seed: int = 42,
) -> pd.DataFrame:
    """Sinh chuỗi khí tượng & độ ẩm đất 3 tầng tổng hợp phục vụ --dry-run và unit test."""
    rng = np.random.default_rng(seed)
    start_date = pd.Timestamp("2025-01-01")
    dates = pd.date_range(start=start_date, periods=n_days, freq="D")

    rows: list[dict[str, Any]] = []
    for cell_id in range(n_cells):
        swvl1 = float(0.32 + 0.03 * np.sin(cell_id * 0.3))
        swvl2 = float(0.35 + 0.02 * np.cos(cell_id * 0.2))
        swvl3 = float(0.39 + 0.01 * np.sin(cell_id * 0.1))

        for day_idx, dt in enumerate(dates):
            seasonal = np.sin(2.0 * np.pi * (day_idx + cell_id % 7) / 30.0)
            t2m = float(28.0 + 2.5 * seasonal + rng.normal(0.0, 0.5))
            d2m = float(min(t2m - 0.5, 22.5 + 1.5 * seasonal + rng.normal(0.0, 0.4)))
            ssrd = float(max(8.0, 18.5 + 3.5 * seasonal + rng.normal(0.0, 1.0)))
            rain_prob = 0.30 if seasonal < 0 else 0.15
            tp = float(rng.exponential(6.0) if rng.random() < rain_prob else 0.0)

            rows.append(
                {
                    "cell_id": int(cell_id),
                    "date": dt,
                    "t2m": round(t2m, 4),
                    "d2m": round(d2m, 4),
                    "ssrd": round(ssrd, 4),
                    "tp": round(tp, 4),
                    "swvl1": round(swvl1, 6),
                    "swvl2": round(swvl2, 6),
                    "swvl3": round(swvl3, 6),
                }
            )

            # Cân bằng nước đơn giản: mưa làm tăng ẩm, ET0 dự kiến làm giảm ẩm
            approx_et0 = max(1.5, 0.15 * t2m + 0.12 * ssrd - 2.2)
            flux_mm = tp - approx_et0
            swvl1 = float(np.clip(swvl1 + 0.0045 * flux_mm + rng.normal(0.0, 0.002), 0.12, 0.55))
            swvl2 = float(np.clip(swvl2 + 0.0022 * flux_mm + 0.05 * (swvl1 - swvl2), 0.14, 0.55))
            swvl3 = float(np.clip(swvl3 + 0.0008 * flux_mm + 0.03 * (swvl2 - swvl3), 0.16, 0.55))

    df = pd.DataFrame(rows)
    df["et0"] = calculate_fao56_et0(df).to_numpy(dtype=np.float64)
    return df


def _resolve_time_column(df: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    """Xác định cột thời gian hoặc tạo `_step_idx` tuần tự theo từng `cell_id`."""
    work = df.copy()
    if "date" in work.columns:
        return work, "date"
    if "time" in work.columns:
        return work, "time"
    work["_step_idx"] = work.groupby("cell_id").cumcount()
    return work, "_step_idx"


def prepare_horizon_dataset(df: pd.DataFrame, horizon: int = 1) -> pd.DataFrame:
    """Chuẩn bị cột `et0` (nếu thiếu) và cột target `target_swvl{1..3}_t{horizon}`."""
    if horizon < 1:
        raise ValueError(f"horizon must be >= 1, got {horizon}")

    work, time_col = _resolve_time_column(df)
    if "et0" not in work.columns:
        work["et0"] = calculate_fao56_et0(work).to_numpy(dtype=np.float64)

    work = work.sort_values(["cell_id", time_col]).reset_index(drop=True)
    target_cols = [f"target_{layer}_t{horizon}" for layer in TARGET_LAYERS]
    if not all(col in work.columns for col in target_cols):
        grouped = work.groupby("cell_id", sort=False)
        for layer, target_col in zip(TARGET_LAYERS, target_cols):
            if target_col not in work.columns:
                work[target_col] = grouped[layer].shift(-horizon)

    work = work.dropna(subset=list(FEATURE_COLUMNS) + target_cols).reset_index(drop=True)
    return work


def run_walk_forward_evaluation(
    df: pd.DataFrame,
    horizon: int = 1,
    n_splits: int = 3,
    min_train_fraction: float = 0.5,
    alpha: float = 1.0,
) -> WalkForwardResult:
    """
    Chạy đánh giá Walk-Forward (expanding window) so sánh `Persistence` và `Ridge`.

    Đảm bảo không rò rỉ thời gian: mọi fold thỏa `max(train_time) < min(val_time)`
    và bộ chuẩn hóa feature (`mean`, `std`) chỉ fit trên tập train của fold đó.
    """
    if n_splits < 1:
        raise ValueError(f"n_splits must be >= 1, got {n_splits}")
    if not (0.1 <= min_train_fraction < 0.95):
        raise ValueError(f"min_train_fraction must be in [0.1, 0.95), got {min_train_fraction}")

    prepared = prepare_horizon_dataset(df, horizon=horizon)
    prepared, time_col = _resolve_time_column(prepared)
    target_cols = [f"target_{layer}_t{horizon}" for layer in TARGET_LAYERS]

    unique_times = np.sort(prepared[time_col].unique())
    n_times = len(unique_times)
    min_train_steps = max(2, int(np.floor(n_times * min_train_fraction)))
    remaining_steps = n_times - min_train_steps
    if remaining_steps < n_splits:
        raise ValueError(
            f"Not enough unique time steps ({n_times}) for n_splits={n_splits} "
            f"with min_train_steps={min_train_steps}."
        )

    val_window = max(1, remaining_steps // n_splits)
    fold_frames: list[pd.DataFrame] = []
    fold_boundaries: list[tuple[Any, Any, Any]] = []
    latest_cell_forecasts: dict[str, float] = {}

    for fold_idx in range(n_splits):
        val_start_idx = min_train_steps + fold_idx * val_window
        val_end_idx = n_times if fold_idx == n_splits - 1 else min(n_times, val_start_idx + val_window)

        train_times = unique_times[:val_start_idx]
        val_times = unique_times[val_start_idx:val_end_idx]

        train_df = prepared[prepared[time_col].isin(train_times)]
        val_df = prepared[prepared[time_col].isin(val_times)]

        fold_boundaries.append((train_times[-1], val_times[0], val_times[-1]))

        y_train = train_df[target_cols].to_numpy(dtype=np.float64)
        y_val = val_df[target_cols].to_numpy(dtype=np.float64)

        # 1. Persistence Baseline: giữ nguyên giá trị hiện tại t -> t+h
        y_pred_pers = val_df[list(TARGET_LAYERS)].to_numpy(dtype=np.float64)

        # 2. Ridge Regression: fit scaler duy nhất trên train_df của fold hiện tại
        x_train_raw = train_df[list(FEATURE_COLUMNS)].to_numpy(dtype=np.float64)
        x_val_raw = val_df[list(FEATURE_COLUMNS)].to_numpy(dtype=np.float64)

        mean_ = np.mean(x_train_raw, axis=0)
        std_ = np.std(x_train_raw, axis=0)
        std_safe = np.where(std_ == 0.0, 1.0, std_)

        x_train_scaled = (x_train_raw - mean_) / std_safe
        x_val_scaled = (x_val_raw - mean_) / std_safe

        ridge = create_ridge_regressor(alpha=alpha)
        ridge.fit(x_train_scaled, y_train)
        y_pred_ridge = np.clip(np.asarray(ridge.predict(x_val_scaled), dtype=np.float64), 0.0, 1.0)

        swvl_t0 = val_df[list(TARGET_LAYERS)].to_numpy(dtype=np.float64)
        precip_h = val_df["tp"].to_numpy(dtype=np.float64) * float(horizon)
        et0_h = val_df["et0"].to_numpy(dtype=np.float64) * float(horizon)

        split_label = f"Fold_{fold_idx + 1}"
        for model_name, y_pred in (("Persistence", y_pred_pers), ("Ridge", y_pred_ridge)):
            df_m = compute_metrics_df(
                y_true=y_val,
                y_pred=y_pred,
                target_names=list(TARGET_LAYERS),
                model_name=model_name,
                split_name=split_label,
            )
            ewb = water_balance_residual(
                swvl1_pred=y_pred[:, 0],
                swvl2_pred=y_pred[:, 1],
                swvl3_pred=y_pred[:, 2],
                swvl1_t0=swvl_t0[:, 0],
                swvl2_t0=swvl_t0[:, 1],
                swvl3_t0=swvl_t0[:, 2],
                precip_h=precip_h,
                et0_h=et0_h,
            )
            df_m["E_wb (mm)"] = ewb
            df_m["Fold"] = fold_idx + 1
            fold_frames.append(df_m)

        if fold_idx == n_splits - 1:
            pred_frame = pd.DataFrame(
                {
                    "cell_id": val_df["cell_id"].to_numpy(),
                    time_col: val_df[time_col].to_numpy(),
                    "theta_hat": y_pred_ridge[:, 0],
                }
            )
            latest_per_cell = (
                pred_frame.sort_values(["cell_id", time_col])
                .groupby("cell_id", as_index=False)
                .last()
            )
            latest_cell_forecasts = {
                f"CELL_{int(row['cell_id']):03d}": round(float(row["theta_hat"]), 4)
                for _, row in latest_per_cell.iterrows()
            }

    fold_metrics_df = pd.concat(fold_frames, ignore_index=True)
    summary_df = (
        fold_metrics_df.groupby(["Model", "Target"], as_index=False)[
            ["RMSE (m3/m3)", "MAE (m3/m3)", "NSE", "R2", "E_wb (mm)"]
        ]
        .mean()
        .sort_values(["Target", "Model"])
        .reset_index(drop=True)
    )

    return WalkForwardResult(
        horizon=horizon,
        n_splits=n_splits,
        fold_metrics_df=fold_metrics_df,
        summary_df=summary_df,
        fold_boundaries=fold_boundaries,
        latest_cell_forecasts=latest_cell_forecasts,
    )


def write_forecast_json_atomic(
    output_dir: Path,
    cell_forecasts: dict[str, float],
    forecast_version: str = "v4.0-ridge-walkforward",
    date_utc7: Optional[str] = None,
    quantile_level: float = 0.5,
) -> Path:
    """
    Ghi tệp dự báo `date=YYYY-MM-DD.json` chuẩn UTC+7 theo cơ chế nguyên tử `.tmp` + `os.replace()`.
    Tương thích trực tiếp với `state_machine_core.load_forecast_utc7`.
    """
    now_utc7 = datetime.now(UTC_PLUS_7)
    resolved_date = date_utc7 or now_utc7.strftime("%Y-%m-%d")
    generated_at_utc7 = now_utc7.isoformat(timespec="seconds")

    cells_payload = {
        cell_id: {
            "theta_hat": round(float(theta_hat), 4),
            "quantile_level": float(quantile_level),
        }
        for cell_id, theta_hat in sorted(cell_forecasts.items())
    }
    payload = {
        "forecast_version": forecast_version,
        "date_utc7": resolved_date,
        "generated_at_utc7": generated_at_utc7,
        "region": "An Giang - Dong Thap",
        "cells": cells_payload,
    }

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    target_path = out_dir / f"date={resolved_date}.json"
    tmp_path = out_dir / f"date={resolved_date}.json.tmp"

    with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
        f.write("\n")

    os.replace(tmp_path, target_path)
    return target_path


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="V4.0 ML Walk-Forward Baseline (Persistence vs. Ridge)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chạy với dữ liệu tổng hợp (không cần data/processed/*.parquet)",
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Thư mục chứa *.parquet")
    parser.add_argument("--split", type=str, default="train", choices=("train", "val", "test"))
    parser.add_argument("--pilot-only", action="store_true", help="Chỉ lọc 42 ô thí điểm (0..41)")
    parser.add_argument("--horizon", type=int, default=1, help="Bước dự báo T+h (mặc định 1)")
    parser.add_argument("--n-splits", type=int, default=3, help="Số fold Walk-Forward")
    parser.add_argument("--alpha", type=float, default=1.0, help="Hệ số điều chuẩn Ridge L2")
    parser.add_argument("--forecast-out-dir", type=Path, default=None, help="Thư mục xuất forecast JSON UTC+7")
    parser.add_argument("--date-utc7", type=str, default=None, help="Ngày dự báo YYYY-MM-DD (múi giờ UTC+7)")
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)

    if args.dry_run:
        df = build_synthetic_era5_df(n_cells=42, n_days=90, seed=args.seed)
    else:
        required_cols = list(FEATURE_COLUMNS) + ["cell_id"]
        optional_time = ("date", "time")
        df = load_era5_split(
            split=args.split,
            data_dir=args.data_dir,
            pilot_only=args.pilot_only,
            required_columns=tuple(c for c in required_cols if c not in optional_time),
        )

    result = run_walk_forward_evaluation(
        df=df,
        horizon=args.horizon,
        n_splits=args.n_splits,
        alpha=args.alpha,
    )

    print(f"=== Walk-Forward Summary (Horizon T+{result.horizon}, Splits={result.n_splits}) ===")
    print(result.summary_df.to_string(index=False))

    if args.forecast_out_dir is not None:
        out_path = write_forecast_json_atomic(
            output_dir=args.forecast_out_dir,
            cell_forecasts=result.latest_cell_forecasts,
            date_utc7=args.date_utc7,
        )
        print(f"Saved atomic UTC+7 forecast JSON: {out_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
