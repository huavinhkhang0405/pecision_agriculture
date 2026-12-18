"""
Atomic UTC+7 Daily Forecast JSON Exporter for V4.0 Batch ML (PoC P5 & P7).

Writes daily soil moisture forecasts to `<output_dir>/date=YYYY-MM-DD.json`
using `Asia/Ho_Chi_Minh` (UTC+7) calendar partitioning and atomic
`.tmp.<pid>` + `flush()` + `os.fsync()` + `os.replace()` semantics so Spark Q1
never reads a partially written JSON file.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import joblib
import numpy as np

from .era5_angiang_loader import default_processed_dir
from .metrics import classify_moisture_bucket
from .train_walkforward import (
    DEFAULT_FC_THRESHOLD,
    DEFAULT_MAD_THRESHOLD,
    build_feature_frame,
    load_agronomic_thresholds,
    load_combined_era5,
)

try:
    VN_TZ: Any = ZoneInfo("Asia/Ho_Chi_Minh")
except ZoneInfoNotFoundError:
    VN_TZ = timezone(timedelta(hours=7))


def resolve_utc7_date(date_str: str | None = None, now_utc7: datetime | None = None) -> str:
    """Resolve and validate a `YYYY-MM-DD` date string in UTC+7 (`Asia/Ho_Chi_Minh`)."""
    if date_str is None:
        current = now_utc7.astimezone(VN_TZ) if now_utc7 is not None else datetime.now(VN_TZ)
        return current.strftime("%Y-%m-%d")

    parsed = datetime.strptime(date_str.strip(), "%Y-%m-%d")
    return parsed.strftime("%Y-%m-%d")


def build_forecast_payload(
    cell_forecasts: dict[str, float],
    *,
    forecast_date_utc7: str,
    model_name: str,
    forecast_version: str = "v4.0-p7-walkforward",
    quantile_level: float = 0.5,
    mad: float = DEFAULT_MAD_THRESHOLD,
    fc: float = DEFAULT_FC_THRESHOLD,
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Build a schema-compliant UTC+7 forecast dictionary."""
    resolved_date = resolve_utc7_date(forecast_date_utc7)
    gen_dt = (
        generated_at.astimezone(VN_TZ)
        if generated_at is not None
        else datetime.now(VN_TZ)
    )
    generated_at_utc7 = gen_dt.isoformat(timespec="seconds")

    cells_payload: dict[str, dict[str, Any]] = {}
    for cell_id, theta_hat in sorted(cell_forecasts.items()):
        clipped = float(np.clip(float(theta_hat), 0.0, 1.0))
        cells_payload[cell_id] = {
            "theta_hat": round(clipped, 4),
            "quantile_level": float(quantile_level),
            "moisture_class": classify_moisture_bucket(clipped, mad=mad, fc=fc),
        }

    return {
        "forecast_version": forecast_version,
        "model_name": model_name,
        "date_utc7": resolved_date,
        "forecast_date_utc7": resolved_date,
        "generated_at_utc7": generated_at_utc7,
        "region": "An Giang - Dong Thap",
        "thresholds": {
            "mad": float(mad),
            "fc": float(fc),
        },
        "cells": cells_payload,
    }


def write_forecast_json_atomic(
    output_dir: Path | str,
    payload: dict[str, Any],
) -> Path:
    """
    Atomically write forecast payload to `<output_dir>/date=YYYY-MM-DD.json`.

    Uses a PID-scoped temporary file in the same directory, `flush()` + `os.fsync()`,
    and `os.replace()` to prevent partial reads by downstream streaming consumers.
    """
    date_utc7 = resolve_utc7_date(str(payload["date_utc7"]))
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    target_path = out_dir / f"date={date_utc7}.json"
    tmp_path = out_dir / f"date={date_utc7}.json.tmp.{os.getpid()}"

    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    return target_path


def generate_synthetic_cell_forecasts(
    forecast_date_utc7: str,
    *,
    n_cells: int = 42,
    seed: int = 42,
) -> dict[str, float]:
    """
    Generate deterministic synthetic forecasts across pilot cells for PoC P5 replay testing.

    Spans DEFICIT (<0.28), SUFFICIENT ([0.28, 0.38)), and SURPLUS (>=0.38) regimes.
    """
    date_bytes = f"{forecast_date_utc7}:{seed}".encode()
    derived_seed = int.from_bytes(hashlib.sha256(date_bytes).digest()[:8], "big")
    rng = np.random.default_rng(derived_seed)

    # Balanced baseline pattern across cells plus deterministic daily jitter
    anchors = np.linspace(0.21, 0.44, n_cells)
    rng.shuffle(anchors)
    jitter = rng.normal(0.0, 0.015, size=n_cells)
    values = np.clip(anchors + jitter, 0.16, 0.50)

    return {
        f"CELL_{idx:03d}": round(float(values[idx]), 4)
        for idx in range(n_cells)
    }


def predict_from_model_artifact(
    artifact_path: Path,
    *,
    data_dir: Path | None = None,
    n_cells: int = 42,
) -> tuple[dict[str, float], str, float, float]:
    """Load a trained P7 `.joblib` model bundle and predict latest pilot cell values."""
    bundle = joblib.load(artifact_path)
    model_name = str(bundle["model_name"])
    is_residual = bool(bundle["is_residual"])
    pipeline = bundle["pipeline"]
    feature_cols: list[str] = list(bundle["feature_cols"])
    mad = float(bundle.get("mad", DEFAULT_MAD_THRESHOLD))
    fc = float(bundle.get("fc", DEFAULT_FC_THRESHOLD))

    resolved_data_dir = Path(data_dir) if data_dir is not None else default_processed_dir()
    df = load_combined_era5(data_dir=resolved_data_dir, pilot_only=True)
    prepared, _ = build_feature_frame(df, horizon=int(bundle.get("horizon", 1)))

    latest_per_cell = (
        prepared[prepared["cell_id"] < n_cells]
        .sort_values(["cell_id", "date"])
        .groupby("cell_id", as_index=False)
        .last()
        .sort_values("cell_id")
    )

    x_latest = latest_per_cell[feature_cols].to_numpy(dtype=np.float64)
    swvl1_latest = latest_per_cell["swvl1"].to_numpy(dtype=np.float64)

    if pipeline is None:
        preds = np.clip(swvl1_latest, 0.0, 1.0)
    elif is_residual:
        delta_hat = pipeline.predict(x_latest)
        preds = np.clip(swvl1_latest + delta_hat, 0.0, 1.0)
    else:
        preds = np.clip(pipeline.predict(x_latest), 0.0, 1.0)

    cell_forecasts = {
        f"CELL_{int(row_cell):03d}": round(float(pred), 4)
        for row_cell, pred in zip(latest_per_cell["cell_id"].to_numpy(), preds)
    }
    return cell_forecasts, model_name, mad, fc


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export atomic UTC+7 daily soil moisture forecast JSON for V4.0 Spark Q1"
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Forecast calendar date YYYY-MM-DD in UTC+7 (defaults to today in Asia/Ho_Chi_Minh)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("v4/data/forecasts"),
        help="Directory to write date=YYYY-MM-DD.json",
    )
    parser.add_argument(
        "--model-artifact",
        type=Path,
        default=None,
        help="Path to trained P7 .joblib model bundle",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Parquet directory used with --model-artifact (default: data/processed)",
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Deterministic synthetic/replay forecast mode for PoC P5 testing",
    )
    parser.add_argument("--n-cells", type=int, default=42, help="Number of pilot cells (default: 42)")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic seed for --synthetic")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    resolved_date = resolve_utc7_date(args.date)
    mad, fc = load_agronomic_thresholds()

    if args.model_artifact is not None:
        if not args.model_artifact.is_file():
            raise FileNotFoundError(f"Model artifact not found: {args.model_artifact}")
        cell_forecasts, model_name, mad, fc = predict_from_model_artifact(
            args.model_artifact,
            data_dir=args.data_dir,
            n_cells=args.n_cells,
        )
        forecast_version = "v4.0-p7-walkforward"
    elif args.synthetic:
        cell_forecasts = generate_synthetic_cell_forecasts(
            resolved_date,
            n_cells=args.n_cells,
            seed=args.seed,
        )
        model_name = "synthetic_replay"
        forecast_version = "v4.0-synthetic-utc7"
    else:
        raise SystemExit(
            "Specify either --model-artifact <path.joblib> or --synthetic to generate forecasts."
        )

    payload = build_forecast_payload(
        cell_forecasts,
        forecast_date_utc7=resolved_date,
        model_name=model_name,
        forecast_version=forecast_version,
        mad=mad,
        fc=fc,
    )
    out_path = write_forecast_json_atomic(args.output_dir, payload)
    print(f"Exported atomic UTC+7 forecast JSON ({len(payload['cells'])} cells): {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
