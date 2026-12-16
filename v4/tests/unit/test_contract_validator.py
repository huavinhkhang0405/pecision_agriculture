"""Unit tests for v4.src.streaming.contract_validator."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jsonschema

from v4.src.streaming.contract_validator import (
    build_dlq_record,
    validate_telemetry_record,
)

V4_ROOT = Path(__file__).resolve().parents[2]
DLQ_SCHEMA_PATH = V4_ROOT / "configs" / "schemas" / "dlq_record.v4.json"
SAMPLE_FIXTURE_PATH = V4_ROOT / "tests" / "fixtures" / "sample_telemetry.jsonl"


def _make_valid_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "cell_id": "CELL_000",
        "station_id": "STN_001",
        "event_uuid": str(uuid.uuid4()),
        "raw_event_time": "2026-12-16T06:00:00Z",
        "EC_w": 1.2,
        "VWC": 0.25,
        "rain_flag": False,
    }
    payload.update(overrides)
    return payload


def test_valid_and_within_bounds_late_telemetry() -> None:
    append_time = datetime(2026, 12, 16, 6, 1, 0, tzinfo=timezone.utc)
    # 60s late (well within [-24h, +5s])
    payload = _make_valid_payload(raw_event_time="2026-12-16T06:00:00Z")
    ok, err, parsed = validate_telemetry_record(json.dumps(payload), append_time)
    assert ok is True
    assert err is None
    assert parsed is not None
    assert parsed["cell_id"] == "CELL_000"

    # Exactly 24h in the past is allowed
    at_lower = (append_time - timedelta(hours=24)).isoformat()
    ok2, err2, _ = validate_telemetry_record(_make_valid_payload(raw_event_time=at_lower), append_time)
    assert ok2 is True
    assert err2 is None

    # Exactly +5s in the future is allowed
    at_upper = (append_time + timedelta(seconds=5)).isoformat()
    ok3, err3, _ = validate_telemetry_record(_make_valid_payload(raw_event_time=at_upper), append_time)
    assert ok3 is True
    assert err3 is None


def test_out_of_bounds_timestamps_rejected() -> None:
    append_time = datetime(2026, 12, 16, 6, 0, 0, tzinfo=timezone.utc)

    too_old = (append_time - timedelta(hours=24, seconds=1)).isoformat()
    ok_old, err_old, parsed_old = validate_telemetry_record(
        _make_valid_payload(raw_event_time=too_old), append_time
    )
    assert ok_old is False
    assert err_old == "OUT_OF_BOUNDS_TIMESTAMP"
    assert parsed_old is None

    too_future = (append_time + timedelta(seconds=6)).isoformat()
    ok_fut, err_fut, parsed_fut = validate_telemetry_record(
        _make_valid_payload(raw_event_time=too_future), append_time
    )
    assert ok_fut is False
    assert err_fut == "OUT_OF_BOUNDS_TIMESTAMP"
    assert parsed_fut is None


def test_schema_and_contract_violations() -> None:
    append_time = datetime(2026, 12, 16, 6, 0, 0, tzinfo=timezone.utc)

    # Malformed JSON
    ok, err, _ = validate_telemetry_record("{not-json", append_time)
    assert ok is False
    assert err == "MALFORMED_JSON"

    # Negative EC_w
    ok, err, _ = validate_telemetry_record(_make_valid_payload(EC_w=-0.5), append_time)
    assert ok is False
    assert err == "SCHEMA_VALIDATION_FAILED"

    # Missing required field
    missing = _make_valid_payload()
    del missing["VWC"]
    ok, err, _ = validate_telemetry_record(missing, append_time)
    assert ok is False
    assert err == "MISSING_REQUIRED_FIELDS"

    # Legacy integer cell_id or extra field rejected
    ok, err, _ = validate_telemetry_record(_make_valid_payload(cell_id=12), append_time)
    assert ok is False
    assert err == "SCHEMA_VALIDATION_FAILED"

    ok, err, _ = validate_telemetry_record(_make_valid_payload(air_temperature=31.0), append_time)
    assert ok is False
    assert err == "SCHEMA_VALIDATION_FAILED"

    # Out-of-region cell_id (only CELL_000..CELL_041 are valid)
    ok, err, _ = validate_telemetry_record(_make_valid_payload(cell_id="CELL_042"), append_time)
    assert ok is False
    assert err == "UNKNOWN_CELL_ID"


def test_dlq_record_conforms_to_dlq_v4_schema() -> None:
    with open(DLQ_SCHEMA_PATH, "r", encoding="utf-8") as f:
        dlq_schema = json.load(f)

    dlq_record = build_dlq_record(
        error_code="OUT_OF_BOUNDS_TIMESTAMP",
        source_topic="sensor_data",
        source_partition=0,
        source_offset=42,
        log_append_time="2026-12-16T06:00:00+00:00",
        raw_payload={"cell_id": "CELL_005", "station_id": "STN_010"},
    )
    jsonschema.validate(instance=dlq_record, schema=dlq_schema)
    assert isinstance(dlq_record["cell_id"], str)


def test_optional_sample_telemetry_fixture_if_present() -> None:
    if not SAMPLE_FIXTURE_PATH.is_file():
        return
    append_time = datetime(2026, 12, 16, 7, 0, 0, tzinfo=timezone.utc)
    valid_count = 0
    invalid_count = 0
    with open(SAMPLE_FIXTURE_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            ok, _, _ = validate_telemetry_record(line, append_time)
            if ok:
                valid_count += 1
            else:
                invalid_count += 1
    assert valid_count > 0
    assert invalid_count > 0
