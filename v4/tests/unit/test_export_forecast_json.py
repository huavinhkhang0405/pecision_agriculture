"""Unit tests for V4.0 Atomic UTC+7 Daily Forecast JSON Exporter."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from v4.src.ml_batch import export_forecast_json as exporter
from v4.src.streaming.state_machine_core import load_forecast_utc7


def test_atomic_write_uses_fsync_and_replace_and_no_leftover_tmp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    fsync_calls: list[int] = []
    replace_calls: list[tuple[Path, Path]] = []

    orig_fsync = os.fsync
    orig_replace = os.replace

    def spy_fsync(fd: int) -> None:
        fsync_calls.append(fd)
        orig_fsync(fd)

    def spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        src_p = Path(src)
        dst_p = Path(dst)
        assert src_p.name.startswith("date=2026-12-18.json.tmp.")
        assert src_p.parent == dst_p.parent
        replace_calls.append((src_p, dst_p))
        orig_replace(src, dst)

    monkeypatch.setattr(os, "fsync", spy_fsync)
    monkeypatch.setattr(os, "replace", spy_replace)

    cells = {f"CELL_{i:03d}": 0.24 + (i % 3) * 0.08 for i in range(42)}
    payload = exporter.build_forecast_payload(
        cells,
        forecast_date_utc7="2026-12-18",
        model_name="RandomForest_Residual",
    )
    out_file = exporter.write_forecast_json_atomic(tmp_path, payload)

    assert len(fsync_calls) == 1
    assert len(replace_calls) == 1
    assert out_file == tmp_path / "date=2026-12-18.json"
    assert out_file.is_file()
    assert not list(tmp_path.glob("*.tmp*"))

    parsed = json.loads(out_file.read_text(encoding="utf-8"))
    assert parsed["date_utc7"] == "2026-12-18"
    assert parsed["forecast_date_utc7"] == "2026-12-18"
    assert parsed["generated_at_utc7"].endswith("+07:00")
    assert parsed["model_name"] == "RandomForest_Residual"
    assert len(parsed["cells"]) == 42


def test_moisture_class_boundaries_and_q1_loader_compat(tmp_path: Path):
    cells = {
        "CELL_000": 0.2799,
        "CELL_001": 0.28,
        "CELL_002": 0.3799,
        "CELL_003": 0.38,
    }
    payload = exporter.build_forecast_payload(
        cells,
        forecast_date_utc7="2026-12-18",
        model_name="RandomForest_Residual",
        mad=0.28,
        fc=0.38,
    )
    exporter.write_forecast_json_atomic(tmp_path, payload)

    assert payload["cells"]["CELL_000"]["moisture_class"] == "DEFICIT"
    assert payload["cells"]["CELL_001"]["moisture_class"] == "SUFFICIENT"
    assert payload["cells"]["CELL_002"]["moisture_class"] == "SUFFICIENT"
    assert payload["cells"]["CELL_003"]["moisture_class"] == "SURPLUS"

    # 2026-12-17T17:00:00Z == 2026-12-18T00:00:00+07:00 (UTC+7 rollover)
    cache: dict = {}
    loaded = load_forecast_utc7("2026-12-17T17:00:00Z", tmp_path, cache)
    assert loaded is not None
    assert loaded["date_utc7"] == "2026-12-18"
    assert loaded["cells"]["CELL_000"]["theta_hat"] == pytest.approx(0.2799, abs=1e-4)
    assert loaded["cells"]["CELL_003"]["moisture_class"] == "SURPLUS"


def test_cli_synthetic_deterministic_and_balanced(tmp_path: Path):
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    rc_a = exporter.main(
        ["--date", "2026-12-18", "--output-dir", str(dir_a), "--synthetic", "--seed", "7"]
    )
    rc_b = exporter.main(
        ["--date", "2026-12-18", "--output-dir", str(dir_b), "--synthetic", "--seed", "7"]
    )
    assert rc_a == 0 and rc_b == 0

    data_a = json.loads((dir_a / "date=2026-12-18.json").read_text(encoding="utf-8"))
    data_b = json.loads((dir_b / "date=2026-12-18.json").read_text(encoding="utf-8"))
    assert data_a["cells"] == data_b["cells"]
    assert len(data_a["cells"]) == 42

    classes = {v["moisture_class"] for v in data_a["cells"].values()}
    assert classes == {"DEFICIT", "SUFFICIENT", "SURPLUS"}
