"""Unit tests for PoC P5 UTC+7 forecast rollover, no negative cache, and emergency override."""

from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from v4.src.ml_batch.export_forecast_json import (
    build_forecast_payload,
    write_forecast_json_atomic,
)
from v4.src.streaming.state_machine_core import (
    StationState,
    load_forecast_utc7,
    process_station_event,
)


def _ev(
    raw_event_time: str,
    vwc: float,
    *,
    ec_w: float = 0.8,
    rain_flag: bool = False,
    station_id: str = "STN_001",
    cell_id: str = "CELL_000",
    kafka_offset: int = 1,
) -> dict[str, Any]:
    return {
        "event_uuid": str(uuid.uuid4()),
        "station_id": station_id,
        "cell_id": cell_id,
        "raw_event_time": raw_event_time,
        "EC_w": ec_w,
        "VWC": vwc,
        "rain_flag": rain_flag,
        "kafka_partition": 0,
        "kafka_offset": kafka_offset,
    }


def _write_forecast(
    forecast_dir: Path,
    date_utc7: str,
    theta_hat: float,
    *,
    model_name: str = "test_model",
) -> Path:
    payload = build_forecast_payload(
        {"CELL_000": theta_hat},
        forecast_date_utc7=date_utc7,
        model_name=model_name,
    )
    return write_forecast_json_atomic(forecast_dir, payload)


def test_utc7_rollover_boundary_and_zero_negative_caching(tmp_path: Path) -> None:
    cache: dict[Any, Any] = {}

    # Day D at 23:59:55+07:00 == 16:59:55Z
    _write_forecast(tmp_path, "2026-12-17", theta_hat=0.25)

    state = StationState(station_id="STN_001")
    out_day1 = process_station_event(
        state,
        _ev("2026-12-17T16:59:55Z", vwc=0.31, kafka_offset=1),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert out_day1.forecast_status == "OK"
    assert out_day1.theta_hat == 0.25

    # Day D+1 at 00:00:05+07:00 == 17:00:05Z -> file missing -> UNKNOWN, NEVER negative-cached
    out_missing = process_station_event(
        state,
        _ev("2026-12-17T17:00:05Z", vwc=0.31, kafka_offset=2),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert out_missing.forecast_status == "UNKNOWN"
    assert out_missing.theta_hat is None
    assert out_missing.decision_reason == "HOLD_OFF_FORECAST_UNKNOWN"
    assert "2026-12-18" not in cache

    # 30s later: atomic forecast file appears via write_forecast_json_atomic -> picked up immediately
    _write_forecast(tmp_path, "2026-12-18", theta_hat=0.36)
    out_loaded = process_station_event(
        state,
        _ev("2026-12-17T17:00:35Z", vwc=0.31, kafka_offset=3),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert out_loaded.forecast_status == "OK"
    assert out_loaded.theta_hat == 0.36
    assert out_loaded.decision_reason == "FORECAST_ASSISTED_HOLD_OFF"


def test_same_date_atomic_replace_invalidates_mtime_cache(tmp_path: Path) -> None:
    cache: dict[Any, Any] = {}
    target = _write_forecast(tmp_path, "2026-12-18", theta_hat=0.30)

    first = load_forecast_utc7("2026-12-17T18:00:00Z", tmp_path, cache)
    assert first is not None and first["cells"]["CELL_000"]["theta_hat"] == 0.30

    # Replace same date file atomically with strictly newer mtime_ns
    old_mtime_ns = target.stat().st_mtime_ns
    _write_forecast(tmp_path, "2026-12-18", theta_hat=0.41)
    if target.stat().st_mtime_ns == old_mtime_ns:
        os.utime(target, ns=(time.time_ns(), old_mtime_ns + 1_000_000))

    second = load_forecast_utc7("2026-12-17T18:01:00Z", tmp_path, cache)
    assert second is not None and second["cells"]["CELL_000"]["theta_hat"] == 0.41


def test_unreadable_or_corrupt_forecast_is_not_negative_cached(tmp_path: Path) -> None:
    cache: dict[Any, Any] = {}
    bad_file = tmp_path / "date=2026-12-18.json"
    bad_file.write_text("{corrupt", encoding="utf-8")

    assert load_forecast_utc7("2026-12-17T18:00:00Z", tmp_path, cache) is None
    assert "2026-12-18" not in cache

    bad_file.write_text(json.dumps({"cells": {"CELL_000": {"theta_hat": 0.29}}}), encoding="utf-8")
    os.utime(bad_file, ns=(time.time_ns(), bad_file.stat().st_mtime_ns + 1_000_000))
    ok = load_forecast_utc7("2026-12-17T18:00:05Z", tmp_path, cache)
    assert ok is not None and ok["cells"]["CELL_000"]["theta_hat"] == 0.29


def test_emergency_low_vwc_override_despite_sufficient_or_surplus_forecast(tmp_path: Path) -> None:
    cache: dict[Any, Any] = {}
    _write_forecast(tmp_path, "2026-12-18", theta_hat=0.35)  # SUFFICIENT [0.28, 0.38)

    # 1) Critical dryness (< vwc_emergency = 0.18) triggers immediate ON override
    state_emerg = StationState(station_id="STN_001", current_command="OFF")
    out_emerg = process_station_event(
        state_emerg,
        _ev("2026-12-17T17:00:05Z", vwc=0.16, ec_w=0.9, kafka_offset=1),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert out_emerg.forecast_status == "OK"
    assert out_emerg.theta_hat == 0.35
    assert out_emerg.raw_command == "ON"
    assert out_emerg.decision_reason == "EMERGENCY_LOW_VWC_OVERRIDE_FORECAST"

    # 2) Moderate dryness (< vwc_mad = 0.28, >= 0.18) debounces to ON despite SURPLUS forecast
    _write_forecast(tmp_path, "2026-12-19", theta_hat=0.45)  # SURPLUS >= 0.38
    state_mad = StationState(station_id="STN_002", current_command="OFF")
    for idx in range(2):
        o = process_station_event(
            state_mad,
            _ev("2026-12-18T17:00:05Z", vwc=0.22, ec_w=0.8, station_id="STN_002", kafka_offset=idx + 1),
            forecast_dir=tmp_path,
            forecast_cache=cache,
        )
        assert o.raw_command == "OFF"
    o3 = process_station_event(
        state_mad,
        _ev("2026-12-18T17:00:15Z", vwc=0.22, ec_w=0.8, station_id="STN_002", kafka_offset=3),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert o3.raw_command == "ON"
    assert o3.decision_reason == "EMERGENCY_OVERRIDE_FORECAST_ON"


def test_salinity_lockout_still_overrides_emergency_low_vwc(tmp_path: Path) -> None:
    cache: dict[Any, Any] = {}
    _write_forecast(tmp_path, "2026-12-18", theta_hat=0.20)  # DEFICIT

    state = StationState(station_id="STN_001", current_command="ON")
    out = process_station_event(
        state,
        _ev("2026-12-17T17:00:05Z", vwc=0.14, ec_w=3.2, kafka_offset=1),
        forecast_dir=tmp_path,
        forecast_cache=cache,
    )
    assert out.raw_command == "OFF"
    assert out.decision_reason == "SALINITY_LOCKOUT"
