"""Unit tests cho FAO-56 ET0, Metrics và ERA5-Land An Giang Loader (V4.0)."""

from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

V4_ROOT = Path(__file__).resolve().parents[2]
if str(V4_ROOT) not in sys.path:
    sys.path.insert(0, str(V4_ROOT))

from src.ml_batch.era5_angiang_loader import load_era5_split
from src.ml_batch.fao56_et0 import calculate_fao56_et0
from src.ml_batch.metrics import (
    compute_metrics_df,
    mae,
    nse,
    r2_score,
    rmse,
    water_balance_residual,
)


def test_calculate_fao56_et0_reference_and_non_negative():
    df = pd.DataFrame(
        {
            "t2m": [28.5, 32.0, 15.0],
            "d2m": [23.0, 22.0, 15.0],
            "ssrd": [18.5, 22.0, 0.0],
        }
    )
    et0 = calculate_fao56_et0(df, default_u2=1.8, albedo=0.23)

    assert len(et0) == 3
    assert (et0 >= 0.0).all()

    # Exact manual check for row 0
    t, td, ssrd = 28.5, 23.0, 18.5
    es = 0.6108 * np.exp((17.27 * t) / (t + 237.3))
    ea = 0.6108 * np.exp((17.27 * td) / (td + 237.3))
    delta = (4098.0 * es) / ((t + 237.3) ** 2)
    gamma = 0.067
    r_n = (1.0 - 0.23) * ssrd * 0.70
    expected_0 = (0.408 * delta * r_n + gamma * (900.0 / (t + 273.15)) * 1.8 * (es - ea)) / (
        delta + gamma * (1.0 + 0.34 * 1.8)
    )
    assert et0.iloc[0] == pytest.approx(expected_0, rel=1e-9)


def test_calculate_fao56_et0_missing_columns():
    df = pd.DataFrame({"t2m": [28.0], "d2m": [22.0]})
    with pytest.raises(ValueError, match="ssrd"):
        calculate_fao56_et0(df)


def test_metrics_scalar_and_water_balance():
    y_true = np.array([0.30, 0.35, 0.40, 0.45])
    y_pred = np.array([0.31, 0.34, 0.39, 0.46])

    assert rmse(y_true, y_pred) == pytest.approx(0.01, abs=1e-9)
    assert mae(y_true, y_pred) == pytest.approx(0.01, abs=1e-9)
    assert nse(y_true, y_pred) == pytest.approx(1.0 - (0.0004 / 0.0125), rel=1e-9)
    assert r2_score(y_true, y_pred) == pytest.approx(nse(y_true, y_pred), rel=1e-9)

    # Constant y_true edge case
    assert nse(np.array([0.3, 0.3]), np.array([0.3, 0.31])) == float("-inf")
    assert r2_score(np.array([0.3, 0.3]), np.array([0.3, 0.31])) == 0.0

    e_wb = water_balance_residual(
        swvl1_pred=np.array([0.32]),
        swvl2_pred=np.array([0.35]),
        swvl3_pred=np.array([0.40]),
        swvl1_t0=np.array([0.30]),
        swvl2_t0=np.array([0.35]),
        swvl3_t0=np.array([0.40]),
        precip_h=np.array([2.0]),
        et0_h=np.array([1.0]),
    )
    # delta_s = 1000 * 0.07 * 0.02 = 1.4 mm; flux = 1.0 mm -> residual = 0.4 mm
    assert e_wb == pytest.approx(0.4, abs=1e-9)


def test_compute_metrics_df_multitarget():
    y_true = np.array([[0.30, 0.35], [0.40, 0.45]])
    y_pred = np.array([[0.31, 0.34], [0.39, 0.46]])
    df_res = compute_metrics_df(y_true, y_pred, ["swvl1", "swvl2"], model_name="RF", split_name="Val")

    assert list(df_res["Target"]) == ["swvl1", "swvl2"]
    assert (df_res["Model"] == "RF").all()
    assert (df_res["Split"] == "Val").all()


def test_era5_angiang_loader_filtering_and_projection(tmp_path: Path):
    df = pd.DataFrame(
        {
            "cell_id": [0, 10, 41, 42, 115],
            "t2m": [28.0, 28.5, 29.0, 29.5, 30.0],
            "d2m": [23.0, 23.1, 23.2, 23.3, 23.4],
            "ssrd": [18.0, 18.2, 18.4, 18.6, 18.8],
            "tp": [0.0, 1.2, 0.5, 0.0, 3.0],
            "et0": [4.1, 4.2, 4.3, 4.4, 4.5],
            "swvl1": [0.30, 0.32, 0.34, 0.36, 0.38],
            "swvl2": [0.35, 0.36, 0.37, 0.38, 0.39],
            "swvl3": [0.40, 0.41, 0.42, 0.43, 0.44],
        }
    )
    df.to_parquet(tmp_path / "train.parquet", index=False)

    pilot_df = load_era5_split("train", data_dir=tmp_path, pilot_only=True, columns=["t2m", "et0"])
    assert set(pilot_df["cell_id"]) == {0, 10, 41}
    assert list(pilot_df.columns) == ["cell_id", "t2m", "et0"]

    with pytest.raises(ValueError, match="Invalid split"):
        load_era5_split("invalid", data_dir=tmp_path)

    with pytest.raises(FileNotFoundError):
        load_era5_split("val", data_dir=tmp_path)
