"""Unit tests cho khung đánh giá ML Walk-Forward (Persistence vs. Ridge) V4.0."""

import json
from pathlib import Path
import sys

import numpy as np
import pytest

V4_ROOT = Path(__file__).resolve().parents[2]
if str(V4_ROOT) not in sys.path:
    sys.path.insert(0, str(V4_ROOT))

from src.ml_batch.walk_forward_baseline import (
    _NumpyRidge,
    build_synthetic_era5_df,
    main,
    run_walk_forward_evaluation,
    write_forecast_json_atomic,
)
from src.streaming.state_machine_core import load_forecast_utc7


def test_walk_forward_persistence_vs_ridge_synthetic():
    df = build_synthetic_era5_df(n_cells=12, n_days=60, seed=42)
    # Xóa cột et0 để kiểm chứng tự động tính lại qua calculate_fao56_et0
    df_no_et0 = df.drop(columns=["et0"])

    result = run_walk_forward_evaluation(
        df=df_no_et0,
        horizon=1,
        n_splits=3,
        min_train_fraction=0.5,
        alpha=1.0,
    )

    assert set(result.fold_metrics_df["Model"]) == {"Persistence", "Ridge"}
    assert set(result.summary_df["Model"]) == {"Persistence", "Ridge"}
    assert set(result.summary_df["Target"]) == {"swvl1", "swvl2", "swvl3"}
    assert len(result.fold_boundaries) == 3

    # Kiểm chứng không rò rỉ thời gian ở mọi fold: max(train_time) < min(val_time)
    for train_end, val_start, val_end in result.fold_boundaries:
        assert train_end < val_start <= val_end

    numeric_cols = ["RMSE (m3/m3)", "MAE (m3/m3)", "NSE", "R2", "E_wb (mm)"]
    assert np.isfinite(result.fold_metrics_df[numeric_cols].to_numpy()).all()
    assert np.isfinite(result.summary_df[numeric_cols].to_numpy()).all()

    swvl1_summary = result.summary_df[result.summary_df["Target"] == "swvl1"].set_index("Model")
    assert swvl1_summary.loc["Ridge", "RMSE (m3/m3)"] < swvl1_summary.loc["Persistence", "RMSE (m3/m3)"]
    assert len(result.latest_cell_forecasts) == 12


def test_numpy_ridge_matches_sklearn_if_available():
    rng = np.random.default_rng(7)
    x = rng.normal(size=(80, 5))
    true_w = np.array([[0.3, -0.2, 0.1, 0.0, 0.4], [-0.1, 0.5, 0.2, -0.3, 0.1]]).T
    y = x @ true_w + np.array([0.25, 0.35]) + rng.normal(scale=0.01, size=(80, 2))

    np_ridge = _NumpyRidge(alpha=1.0).fit(x[:60], y[:60])
    np_preds = np_ridge.predict(x[60:])
    assert np_preds.shape == (20, 2)
    assert np.isfinite(np_preds).all()

    try:
        from sklearn.linear_model import Ridge

        sk_ridge = Ridge(alpha=1.0, fit_intercept=True).fit(x[:60], y[:60])
        sk_preds = sk_ridge.predict(x[60:])
        assert np_preds == pytest.approx(sk_preds, abs=1e-8)
    except ImportError:
        # Trên môi trường CI không có scikit-learn, kiểm tra trực tiếp sai số với ground truth
        assert np.mean(np.abs(np_preds - y[60:])) < 0.05


def test_write_forecast_json_atomic_and_state_machine_compat(tmp_path: Path):
    forecasts = {f"CELL_{idx:03d}": 0.28 + idx * 0.002 for idx in range(42)}
    out_file = write_forecast_json_atomic(
        output_dir=tmp_path,
        cell_forecasts=forecasts,
        date_utc7="2026-12-17",
    )

    assert out_file.name == "date=2026-12-17.json"
    assert out_file.is_file()
    assert not list(tmp_path.glob("*.tmp"))

    raw = json.loads(out_file.read_text(encoding="utf-8"))
    assert raw["forecast_version"] == "v4.0-ridge-walkforward"
    assert raw["date_utc7"] == "2026-12-17"
    assert raw["generated_at_utc7"].endswith("+07:00")
    assert len(raw["cells"]) == 42

    # 2026-12-17T01:00:00+07:00 == 2026-12-16T18:00:00Z
    cache: dict = {}
    loaded = load_forecast_utc7("2026-12-16T18:00:00Z", tmp_path, cache)
    assert loaded is not None
    assert loaded["date_utc7"] == "2026-12-17"
    assert loaded["cells"]["CELL_000"]["theta_hat"] == pytest.approx(0.28, abs=1e-4)


def test_walk_forward_cli_dry_run(tmp_path: Path):
    rc = main(
        [
            "--dry-run",
            "--n-splits",
            "2",
            "--forecast-out-dir",
            str(tmp_path),
            "--date-utc7",
            "2026-12-17",
        ]
    )
    assert rc == 0
    forecast_file = tmp_path / "date=2026-12-17.json"
    assert forecast_file.is_file()
    payload = json.loads(forecast_file.read_text(encoding="utf-8"))
    assert len(payload["cells"]) == 42
