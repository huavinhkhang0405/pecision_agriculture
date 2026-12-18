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
    kafka_partition: int = 0,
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
        "kafka_partition": kafka_partition,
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


def test_tie_break_deterministic_by_event_time_partition_and_offset() -> None:
    t0 = "2026-12-16T01:00:00+00:00"
    state_a = StationState(station_id="STN_001")
    state_b = StationState(station_id="STN_001")

    batch_order_1 = [
        _ev(t0, vwc=0.25, ec_w=1.0, kafka_offset=10),
        _ev(t0, vwc=0.25, ec_w=2.0, kafka_offset=20),
    ]
    batch_order_2 = list(reversed(batch_order_1))

    res_a = process_station_batch(state_a, batch_order_1)
    res_b = process_station_batch(state_b, batch_order_2)

    assert [r.kafka_offset for r in res_a] == [10, 20]
    assert [r.kafka_offset for r in res_b] == [10, 20]
    assert [r.ignored_late for r in res_a] == [False, False]
    assert [r.ignored_late for r in res_b] == [False, False]
    assert state_a.last_kafka_offset == state_b.last_kafka_offset == 20

    # Same timestamp with smaller/equal offset must be ignored
    dup_out = process_station_event(state_a, _ev(t0, vwc=0.25, ec_w=1.0, kafka_offset=15))
    assert dup_out.ignored_late is True
    assert state_a.last_kafka_offset == 20


def test_same_timestamp_ordering_uses_partition_then_partition_offset() -> None:
    t0 = "2026-12-16T01:00:00+00:00"
    state = StationState(station_id="STN_001")

    outputs = process_station_batch(
        state,
        [
            _ev(t0, vwc=0.25, kafka_partition=1, kafka_offset=2),
            _ev(t0, vwc=0.25, kafka_partition=0, kafka_offset=100),
        ],
    )

    assert [(out.kafka_partition, out.kafka_offset) for out in outputs] == [(0, 100), (1, 2)]
    assert not any(out.ignored_late for out in outputs)
    assert state.last_kafka_partition == 1
    assert state.last_kafka_offset == 2

    state = StationState.from_dict(state.to_dict())
    older_partition_event = process_station_event(
        state, _ev(t0, vwc=0.25, kafka_partition=0, kafka_offset=101)
    )
    assert older_partition_event.ignored_late is True
    assert state.last_kafka_partition == 1
    assert state.last_kafka_offset == 2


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


def test_salinity_leaching_when_rain_and_elevated_ec_e_72h() -> None:
    state = StationState(station_id="STN_001")
    t0 = datetime(2026, 12, 16, 4, 0, 0, tzinfo=timezone.utc)

    # Accumulate elevated 72h salinity (ec_e_72h = 2.5 > 1.5 safe max)
    process_station_event(state, _ev(t0.isoformat(), vwc=0.35, ec_w=2.5, kafka_offset=1))
    process_station_event(
        state, _ev((t0 + timedelta(seconds=30)).isoformat(), vwc=0.35, ec_w=2.5, kafka_offset=2)
    )
    assert state.ec_e_72h > 1.5

    # Rain with fresh water (EC_w <= 1.5) and VWC < 0.50 triggers controlled leaching after k_on=3
    for i in range(2):
        out = process_station_event(
            state,
            _ev(
                (t0 + timedelta(seconds=40 + 10 * i)).isoformat(),
                vwc=0.35,
                ec_w=0.8,
                rain_flag=True,
                kafka_offset=3 + i,
            ),
        )
        assert out.raw_command == "OFF"

    out_leach = process_station_event(
        state,
        _ev(
            (t0 + timedelta(seconds=60)).isoformat(),
            vwc=0.35,
            ec_w=0.8,
            rain_flag=True,
            kafka_offset=5,
        ),
    )
    assert out_leach.raw_command == "ON"
    assert out_leach.decision_reason == "RAIN_LEACHING_ON"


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


def test_pre_dedup_station_latest_ignores_late_rows_and_uses_partition_order() -> None:
    rows = [
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:00Z", "kafka_offset": 1},
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:10Z", "kafka_partition": 0, "kafka_offset": 5},
        {"station_id": "STN_001", "raw_event_time": "2026-12-16T00:00:10Z", "kafka_partition": 1, "kafka_offset": 2},
        {
            "station_id": "STN_001",
            "raw_event_time": "2026-12-16T00:00:10Z",
            "kafka_partition": 1,
            "kafka_offset": 99,
            "ignored_late": True,
        },
        {"station_id": "STN_002", "raw_event_time": "2026-12-16T00:00:05Z", "kafka_offset": 3},
    ]
    deduped = pre_dedup_station_latest(rows)
    by_station = {r["station_id"]: r for r in deduped}
    assert len(deduped) == 2
    assert by_station["STN_001"]["kafka_partition"] == 1
    assert by_station["STN_001"]["kafka_offset"] == 2
    assert by_station["STN_002"]["kafka_offset"] == 3


def test_hysteresis_band_holds_state_without_oscillation() -> None:
    t0 = datetime(2026, 12, 16, 5, 0, 0, tzinfo=timezone.utc)

    # When OFF, readings inside [0.28, 0.38) must keep OFF and not increment k_on_count
    off_state = StationState(station_id="STN_001", current_command="OFF", k_on_count=2)
    out_off = process_station_event(off_state, _ev(t0.isoformat(), vwc=0.32))
    assert out_off.raw_command == "OFF"
    assert out_off.decision_reason == "HOLD_OFF"
    assert off_state.k_on_count == 0

    # When ON, readings inside [0.28, 0.38) must keep ON and not increment k_off_count
    on_state = StationState(station_id="STN_001", current_command="ON", k_off_count=4)
    out_on = process_station_event(on_state, _ev(t0.isoformat(), vwc=0.32))
    assert out_on.raw_command == "ON"
    assert out_on.decision_reason == "HOLD_ON"
    assert on_state.k_off_count == 0


def test_late_event_does_not_reset_k_on_count() -> None:
    state = StationState(station_id="STN_001", current_command="OFF", k_on_count=2)
    t0 = datetime(2026, 12, 16, 6, 0, 0, tzinfo=timezone.utc)
    process_station_event(state, _ev(t0.isoformat(), vwc=0.25))
    assert state.current_command == "ON"

    # Reset scenario: k_on_count=2, latest at t0, then late event (30s old) with wet VWC=0.45
    state2 = StationState(station_id="STN_002", current_command="OFF", k_on_count=2)
    process_station_event(
        state2, _ev(t0.isoformat(), vwc=0.25, station_id="STN_002", kafka_offset=10)
    )
    # 2 dry -> k_on_count=2 -> 3rd dry -> ON; test partial k_on_count=2 preserved across late wet msg:
    state3 = StationState(station_id="STN_003", current_command="OFF")
    process_station_event(state3, _ev(t0.isoformat(), vwc=0.25, station_id="STN_003", kafka_offset=1))
    process_station_event(
        state3, _ev((t0 + timedelta(seconds=10)).isoformat(), vwc=0.25, station_id="STN_003", kafka_offset=2)
    )
    assert state3.k_on_count == 2
    late_wet = process_station_event(
        state3, _ev((t0 - timedelta(seconds=45)).isoformat(), vwc=0.45, station_id="STN_003", kafka_offset=3)
    )
    assert late_wet.ignored_late is True
    assert state3.k_on_count == 2
    assert state3.current_command == "OFF"


def test_ec_72h_caps_dt_at_60s_and_triggers_lockout_at_threshold() -> None:
    state = StationState(station_id="STN_001", current_command="ON")
    t0 = datetime(2026, 12, 16, 7, 0, 0, tzinfo=timezone.utc)

    # First event seeds timestamp with dt=0
    process_station_event(state, _ev(t0.isoformat(), vwc=0.24, ec_w=3.0, kafka_offset=1))
    assert state.ec_e_72h == 3.0

    # 10 minutes later, fresh water arrives (EC_w=1.0) -> dt is capped to 60s
    t1 = t0 + timedelta(minutes=10)
    out1 = process_station_event(state, _ev(t1.isoformat(), vwc=0.24, ec_w=1.0, kafka_offset=2))
    assert sum(state.ring_dt_sec) == 60.0
    assert abs(out1.ec_e_72h - 1.0) < 1e-6

    # Subsequent event with EC_w=5.0 for 60s raises ec_e_72h = (1*60 + 5*60)/120 = 3.0 -> lockout
    t2 = t1 + timedelta(minutes=2)
    out2 = process_station_event(state, _ev(t2.isoformat(), vwc=0.24, ec_w=5.0, kafka_offset=3))
    assert out2.ec_e_72h >= 3.0
    assert out2.raw_command == "OFF"
    assert out2.decision_reason == "SALINITY_LOCKOUT"


def test_saturation_debounce_turns_off_after_k_off() -> None:
    state = StationState(station_id="STN_001", current_command="ON")
    t0 = datetime(2026, 12, 16, 8, 0, 0, tzinfo=timezone.utc)
    for i in range(5):
        out = process_station_event(
            state, _ev((t0 + timedelta(seconds=10 * i)).isoformat(), vwc=0.55, kafka_offset=i + 1)
        )
        assert out.raw_command == "ON"
        assert out.decision_reason == "HOLD_ON_DEBOUNCING_OFF"

    out6 = process_station_event(
        state, _ev((t0 + timedelta(seconds=50)).isoformat(), vwc=0.55, kafka_offset=6)
    )
    assert out6.raw_command == "OFF"
    assert out6.decision_reason == "SATURATION_DEBOUNCE_OFF"


def test_forecast_utc7_day_boundary_and_state_roundtrip(tmp_path: Path) -> None:
    cache: dict[str, dict[str, object]] = {}
    # 2026-12-16T16:59:59Z == 2026-12-16T23:59:59+07:00 (date=2026-12-16)
    # 2026-12-16T17:00:00Z == 2026-12-17T00:00:00+07:00 (date=2026-12-17)
    for day in ("2026-12-16", "2026-12-17"):
        (tmp_path / f"date={day}.json").write_text(
            json.dumps(
                {
                    "forecast_version": "4.0",
                    "date_utc7": day,
                    "cells": {"CELL_000": {"theta_hat": 0.29 if day == "2026-12-16" else 0.35}},
                }
            ),
            encoding="utf-8",
        )

    f1 = load_forecast_utc7("2026-12-16T16:59:59Z", tmp_path, cache)
    f2 = load_forecast_utc7("2026-12-16T17:00:00Z", tmp_path, cache)
    assert f1 is not None and f1["cells"]["CELL_000"]["theta_hat"] == 0.29
    assert f2 is not None and f2["cells"]["CELL_000"]["theta_hat"] == 0.35

    state = StationState(station_id="STN_009", current_command="ON", k_off_count=3, ec_e_72h=1.4)
    restored = StationState.from_dict(state.to_dict())
    assert restored == state
