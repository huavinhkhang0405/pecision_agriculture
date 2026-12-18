"""Unit tests for V4.0 PoC P7 Walk-Forward ML Suite (no Parquet dependency)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from v4.src.ml_batch.metrics import (
    classify_moisture_bucket,
    compute_class_distribution,
    compute_quantile_distribution,
    skill_score,
)
from v4.src.ml_batch.train_walkforward import (
    MODEL_NAMES,
    build_feature_frame,
    generate_annual_walkforward_splits,
    generate_chronological_splits,
    run_p7_walkforward_suite,
)


def _make_multiyear_synthetic_df(
    n_cells: int = 6,
    start_year: int = 2020,
    end_year: int = 2024,
    seed: int = 42,
) -> pd.DataFrame:
    """Create a synthetic multi-year ERA5-like DataFrame covering dry and wet seasons."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range(f"{start_year}-01-01", f"{end_year}-12-31", freq="D")
    rows: list[dict[str, object]] = []

    for cell_id in range(n_cells):
        swvl1 = 0.32 + 0.02 * np.sin(cell_id)
        swvl2 = 0.35
        swvl3 = 0.39
        lat = 10.5 + 0.05 * cell_id
        lon = 105.0 + 0.05 * cell_id

        for dt in dates:
            doy = dt.dayofyear
            seasonal = np.sin(2.0 * np.pi * (doy - 120) / 365.25)
            t2m = float(28.0 + 2.0 * np.cos(2.0 * np.pi * doy / 365.25) + rng.normal(0.0, 0.4))
            d2m = float(min(t2m - 0.8, 22.0 + 1.5 * seasonal + rng.normal(0.0, 0.4)))
            ssrd = float(max(8.0, 18.0 - 3.0 * seasonal + rng.normal(0.0, 0.8)))
            rain_prob = 0.45 if seasonal > 0 else 0.10
            tp = float(rng.exponential(8.0) if rng.random() < rain_prob else 0.0)

            rows.append(
                {
                    "cell_id": cell_id,
                    "latitude": lat,
                    "longitude": lon,
                    "date": dt,
                    "t2m": t2m,
                    "d2m": d2m,
                    "ssrd": ssrd,
                    "tp": tp,
                    "swvl1": swvl1,
                    "swvl2": swvl2,
                    "swvl3": swvl3,
                }
            )

            approx_et0 = max(1.8, 0.14 * t2m + 0.11 * ssrd - 2.0)
            flux = tp - approx_et0
            swvl1 = float(np.clip(swvl1 + 0.005 * flux - 0.04 * (swvl1 - 0.33) + rng.normal(0.0, 0.001), 0.14, 0.52))
            swvl2 = float(np.clip(swvl2 + 0.002 * flux + 0.05 * (swvl1 - swvl2), 0.16, 0.52))
            swvl3 = float(np.clip(swvl3 + 0.001 * flux + 0.03 * (swvl2 - swvl3), 0.18, 0.52))

    return pd.DataFrame(rows)


def test_chronological_splits_have_zero_future_leakage():
    dates = pd.Series(pd.date_range("2019-01-01", "2023-12-31", freq="D"))
    annual_folds = generate_annual_walkforward_splits(dates, val_years=(2020, 2021, 2022, 2023))
    assert len(annual_folds) == 4

    for train_idx, val_idx, meta in annual_folds:
        assert len(train_idx) > 0 and len(val_idx) > 0
        assert set(train_idx).isdisjoint(set(val_idx))
        assert dates.iloc[train_idx].max() < dates.iloc[val_idx].min()
        assert meta["train_end"] < meta["val_start"]

    generic_folds = generate_chronological_splits(dates[:200], n_splits=3, min_train_fraction=0.5)
    assert len(generic_folds) == 3
    for train_idx, val_idx, _ in generic_folds:
        assert dates.iloc[train_idx].max() < dates.iloc[val_idx].min()


def test_skill_score_and_distribution_guardrails():
    y_true = np.array([0.20, 0.30, 0.40, 0.50])
    y_pers = np.array([0.22, 0.28, 0.38, 0.48])  # MSE = 0.0004
    y_better = np.array([0.21, 0.30, 0.40, 0.49])  # MSE = 0.00005
    y_worse = np.array([0.25, 0.35, 0.45, 0.55])  # MSE = 0.0025

    assert skill_score(y_true, y_pers, y_pers) == pytest.approx(0.0)
    assert skill_score(y_true, y_better, y_pers) == pytest.approx(0.875)
    assert skill_score(y_true, y_worse, y_pers) < 0.0
    assert skill_score(np.array([0.3, 0.3]), np.array([0.3, 0.3]), np.array([0.3, 0.3])) == 0.0
    assert skill_score(np.array([0.3, 0.4]), np.array([0.3, 0.3]), np.array([0.3, 0.4])) == float("-inf")

    assert classify_moisture_bucket(0.2799) == "DEFICIT"
    assert classify_moisture_bucket(0.28) == "SUFFICIENT"
    assert classify_moisture_bucket(0.3799) == "SUFFICIENT"
    assert classify_moisture_bucket(0.38) == "SURPLUS"

    balanced = np.array([0.22, 0.25, 0.30, 0.35, 0.40, 0.45])
    dist_ok = compute_class_distribution(balanced, mad=0.28, fc=0.38, max_skew_pct=70.0)
    assert dist_ok["skew_ok"] is True
    assert dist_ok["max_class_pct"] == pytest.approx(33.33, abs=0.05)

    skewed = np.array([0.20] * 8 + [0.32, 0.40])
    dist_bad = compute_class_distribution(skewed, mad=0.28, fc=0.38, max_skew_pct=70.0)
    assert dist_bad["skew_ok"] is False
    assert dist_bad["max_class_pct"] == 80.0

    q_dist = compute_quantile_distribution(balanced, q33=0.27, q67=0.37, max_skew_pct=70.0)
    assert q_dist["skew_ok"] is True
    assert set(q_dist["percentages"].keys()) == {"DRY", "NORMAL", "WET"}


def test_p7_walkforward_suite_four_models_synthetic():
    df = _make_multiyear_synthetic_df(n_cells=6, start_year=2020, end_year=2024, seed=42)
    prepared, feature_cols = build_feature_frame(df, horizon=1)
    assert not any(c.endswith("_scaled") for c in feature_cols)
    assert "doy_sin" in feature_cols and "water_balance_7d" in feature_cols
    assert not prepared.empty

    report, bundle = run_p7_walkforward_suite(
        df,
        horizon=1,
        holdout_year=2024,
        n_estimators=10,
        seed=42,
    )

    assert set(report["holdout_comparison"].keys()) == set(MODEL_NAMES)
    assert report["dev_period"]["end_date"] < report["holdout_period"]["start_date"]
    assert report["holdout_period"]["label"] == "2024"
    assert report["winning_model"]["model_name"] in MODEL_NAMES
    assert bundle["model_name"] == report["winning_model"]["model_name"]

    for model_name in MODEL_NAMES:
        for period in ("full_year", "dry_season_t1_t5"):
            metrics = report["holdout_comparison"][model_name][period]
            for key in ("RMSE", "MAE", "R2", "NSE", "SS"):
                assert np.isfinite(metrics[key])

    assert report["acceptance_checks"]["full_year_2024_ss_positive"] is True
    assert report["acceptance_checks"]["holdout_2024_dry_ss_positive"] is True
    assert report["acceptance_checks"]["cv_dry_ss_positive"] is True
    assert report["acceptance_checks"]["class_skew_ok"] is True
    assert report["acceptance_checks"]["p7_passed"] is True

    monthly = report["dry_season_2024_monthly_diagnostics"]
    assert list(monthly.keys()) == [f"month_{m}" for m in (1, 2, 3, 4, 5)]
    for month_stats in monthly.values():
        for field in ("mean_tp", "mean_delta_true", "mean_delta_pred", "pers_rmse", "model_rmse", "ss"):
            assert np.isfinite(month_stats[field])
    assert "April 2024" in report["el_nino_dry_season_note"]

