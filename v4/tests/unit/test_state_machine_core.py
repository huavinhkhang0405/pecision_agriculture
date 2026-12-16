"""Unit tests for v4.src.streaming.state_machine_core (pure Python)."""

from __future__ import annotations

import json
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from v4.src.streaming.q1_fast_path import pre_dedup_station_latest
from v4.src.streaming.state_machine_core import (
    StationState,
    load_forecast_utc7,
    process_station_batch,
    process_station_event,
)


def _ev(
    raw_event_time: str,
    vwc: float,
    ec_w: float = 1.0,
    rain_flag: bool = False,
    kafka_offset: int = 1,
    station_id: str = "STN_001",
    cell_id: str = "CELL_000",
) -> dict[str, object]:
    return {
        "event_uuid": str(uuid.uuid4()),
        "station_id": station_id,
        "cell_id": cell_id,
        "raw_event_time": raw_event_time,
        "EC_w": ec_w,
        "VWC": vwc,
        "rain_flag": rain_flag,
        "kafka_offset": kafka_offset,
    }


def test_state_machine_core_does_not_import_pyspark() -> None:
    assert "pyspark" not in sys.modules


def test_debouncing_k_on_3_and_k_off_6() -> None:
    state = StationState(station_id="STN_001")
    t0 = datetime(2026, 12, 16, 0, 0, 0, tzinfo=timezone.utc)

    # 2 dry readings -> still OFF
    for i in range(2):
        out = process_station_event(state, _ev((t0 + timedelta(seconds=10 * i)).isoformat(), vwc=0.22))
        assert out.raw_command == "OFF"

    # 3rd dry reading -> ON
    out3 = process_station_event(state, _ev((t0 + timedelta(seconds=20)).isoformat(), vwc=0.22))
    assert out3.raw_command == "ON"
    assert out3.decision_reason == "DEBOUNCE_ON"

    # 5 wet readings (VWC >= 0.38) -> still ON
    for i in range(5):
        out = process_station_event(
            state, _ev((t0 + timedelta(seconds=30 + 10 * i)).isoformat(), vwc=0.40)
        )
        assert out.raw_command == "ON"

    # 6th wet reading -> OFF
    out_off = process_station_event(state, _ev((t0 + timedelta(seconds=80)).isoformat(), vwc=0.40))
    assert out_off.raw_command == "OFF"
    assert out_off.decision_reason == "DEBOUNCE_OFF"


def test_tie_break_deterministic_by_raw_event_time_and_kafka_offset() -> None:
    t0 = "2026-12-16T01:00:00+00:00"
    state_a = StationState(station_id="STN_001")
    state_b = StationState(station_id="STN_001")

    batch_order_1 = [
        _ev(t0, vwc=0.25, ec_w=1.0, kafka_offset=10),
        _ev(t0, vwc=0.25, ec_w=4.5, kafka_offset=20),
    ]
    batch_order_2 = list(reversed(batch_order_1))

    res_a = process_station_batch(state_a, batch_order_1)
    res_b = process_station_batch(state_b, batch_order_2)

    assert [r.kafka_offset for r in res_a] == [10, 20]
    assert [r.kafka_offset for r in res_b] == [10, 20]
    assert res_a[0].ignored_late is False
    assert res_a[1].ignored_late is True
    assert state_a.ec_e_72h == state_b.ec_e_72h == 1.0


def test_late_event_does_not_reset_k_off() -> None:
    state = StationState(station_id="STN_001", current_command="ON", k_off_count=4)
    t0 = datetime(2026, 12, 16, 2, 0, 0, tzinfo=timezone.utc)
    process_station_event(state, _ev(t0.isoformat(), vwc=0.40))
    assert state.k_off_count == 5

    # Late event (dt <= 0) with dry VWC must be ignored and NOT reset k_off_count
    late_out = process_station_event(
        state, _ev((t0 - timedelta(seconds=30)).isoformat(), vwc=0.20)
    )
    assert late_out.ignored_late is True
    assert state.k_off_count == 5
    assert state.current_command == "ON"


def test_96h_signal_loss_clears_72h_ring_buffer_before_adding_new_dt() -> None:
    state = StationState(station_id="STN_001")
    t0 = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)

    # Populate ring buffer with high EC_w = 2.8
    process_station_event(state, _ev(t0.isoformat(), vwc=0.30, ec_w=2.8))
    process_station_event(state, _ev((t0 + timedelta(seconds=30)).isoformat(), vwc=0.30, ec_w=2.8))
    assert abs(state.ec_e_72h - 2.8) < 1e-6

    # Jump 96 hours forward: all 72 slots must be cleared before adding min(dt, 60s)
    t96 = t0 + timedelta(hours=96)
    out = process_station_event(state, _ev(t96.isoformat(), vwc=0.30, ec_w=0.6))
    assert abs(out.ec_e_72h - 0.6) < 1e-6


def test_salinity_lockout_forces_off() -> None:
    state = StationState(station_id="STN_001", current_command="ON")
    out = process_station_event(
        state, _ev("2026-12-16T03:00:00Z", vwc=0.20, ec_w=3.2)
    )
    assert out.raw_command == "OFF"
    assert out.decision_reason == "SALINITY_LOCKOUT"


def test_forecast_utc7_no_negative_caching(tmp_path: Path) -> None:
    # 2026-12-15T18:30:00Z == 2026-12-16T01:30:00+07:00 -> date=2026-12-16.json
    event_ts = "2026-12-15T18:30:00Z"
    cache: dict[str, dict[str, object]] = {}

    missing = load_forecast_utc7(event_ts, tmp_path, cache)
    assert missing is None
    assert "2026-12-16" not in cache

    forecast_file = tmp_path / "date=2026-12-16.json"
    forecast_file.write_text(
        json.dumps(
            {
                "forecast_version": "4.0",
                "date_utc7": "2026-12-16",
                "cells": {"CELL_000": {"theta_hat": 0.31, "quantile_level": 0.5}},
            }
        ),
        encoding="utf-8",
    )

    loaded = load_forecast_utc7(event_ts, tmp_path, cache)
    assert loaded is not None
    assert loaded["cells"]["CELL_000"]["theta_hat"] == 0.31
    assert "2026-12-16" in cache


def test_pre_dedup_station_latest_keeps_max_event_time_and_offset() -> None:
    rows = [
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:00Z", "kafka_offset": 1},
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:10Z", "kafka_offset": 2},
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:10Z", "kafka_offset": 5},
        {"station_id": "STN_002", "raw_event_time": "2026-12-16T00:00:05Z", "kafka_offset": 3},
    ]
    deduped = pre_dedup_station_latest(rows)
    by_station = {r["station_id"]: r for r in deduped}
    assert len(deduped) == 2
    assert by_station["STN_001"]["kafka_offset"] == 5
    assert by_station["STN_002"]["kafka_offset"] == 3
