"""Unit tests cho IoT Telemetry Simulator `--dry-run` và các chế độ PoC P2-P6."""

import hashlib
import json
import sys
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import jsonschema

V4_ROOT = Path(__file__).resolve().parents[2]
if str(V4_ROOT) not in sys.path:
    sys.path.insert(0, str(V4_ROOT))

from src.simulator.kafka_telemetry_sim import load_station_states, main, run_simulation
from src.streaming.contract_validator import ContractValidator

TELEMETRY_V4_FALLBACK_SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "required": [
        "schema_version",
        "event_uuid",
        "station_id",
        "cell_id",
        "raw_event_time",
        "EC_w",
        "VWC",
        "rain_flag",
    ],
    "properties": {
        "schema_version": {"type": "string", "enum": ["telemetry.v4"]},
        "event_uuid": {"type": "string", "minLength": 36, "maxLength": 36},
        "station_id": {"type": "string", "pattern": "^STN_[0-9]{3}$"},
        "cell_id": {"type": "string", "pattern": "^CELL_[0-9]{3}$"},
        "raw_event_time": {"type": "string", "format": "date-time"},
        "EC_w": {"type": "number", "minimum": 0.0},
        "VWC": {"type": "number", "minimum": 0.0, "maximum": 1.0},
        "rain_flag": {"type": "boolean"},
    },
    "additionalProperties": False,
}


def _load_telemetry_schema() -> dict:
    schema_file = V4_ROOT / "configs" / "schemas" / "telemetry.v4.json"
    if schema_file.is_file():
        return json.loads(schema_file.read_text(encoding="utf-8"))
    return TELEMETRY_V4_FALLBACK_SCHEMA


def _parse_utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts).astimezone(UTC)


def test_load_station_states_42_cells_500_stations():
    states = load_station_states()
    assert len(states) == 500
    assert len({s.station_id for s in states}) == 500
    valid_cells = {f"CELL_{i:03d}" for i in range(42)}
    assert {s.cell_id for s in states} == valid_cells


def test_simulator_dryrun_schema_and_unique_uuids(tmp_path: Path):
    out_file = tmp_path / "sim_out.jsonl"
    sent = run_simulation(
        rate=500.0,
        duration_sec=1.0,
        dry_run=True,
        output_path=out_file,
        extreme_ec_prob=0.15,
        late_prob=0.10,
        invalid_prob=0.0,
        seed=123,
    )
    assert sent == 500

    schema = _load_telemetry_schema()
    valid_cells = {f"CELL_{i:03d}" for i in range(42)}
    lines = out_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 500

    uuids = set()
    extreme_count = 0
    for line in lines:
        rec = json.loads(line)
        jsonschema.validate(instance=rec, schema=schema)
        assert rec["cell_id"] in valid_cells
        parsed_uuid = uuid.UUID(rec["event_uuid"])
        assert parsed_uuid.version == 4
        uuids.add(rec["event_uuid"])
        if rec["EC_w"] >= 3.5:
            extreme_count += 1

    assert len(uuids) == 500
    assert extreme_count > 0


def test_simulator_cli_dryrun_with_fault_injection(tmp_path: Path):
    out_file = tmp_path / "cli_out.jsonl"
    rc = main(
        [
            "--rate",
            "200",
            "--duration",
            "0.5",
            "--dry-run",
            "--output",
            str(out_file),
            "--invalid-prob",
            "0.2",
        ]
    )
    assert rc == 0
    lines = out_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 100


def test_simulator_mode_burst_dryrun(tmp_path: Path):
    out_file = tmp_path / "burst.jsonl"
    sent = run_simulation(
        mode="burst",
        total_messages=5000,
        dry_run=True,
        output_path=out_file,
        seed=7,
    )
    assert sent == 5000
    lines = out_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 5000
    schema = _load_telemetry_schema()
    jsonschema.validate(instance=json.loads(lines[0]), schema=schema)
    jsonschema.validate(instance=json.loads(lines[-1]), schema=schema)


def test_simulator_mode_tidal_salinity(tmp_path: Path):
    out_file = tmp_path / "tidal.jsonl"
    sent = run_simulation(
        mode="tidal_salinity",
        total_messages=600,
        rate=2000.0,
        sim_hours=24.84,
        dry_run=True,
        output_path=out_file,
        seed=11,
    )
    assert sent == 600
    schema = _load_telemetry_schema()
    ec_values = []
    for line in out_file.read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        jsonschema.validate(instance=rec, schema=schema)
        ec_values.append(rec["EC_w"])
    assert max(ec_values) >= 3.0
    assert min(ec_values) < 1.5


def test_simulator_mode_late_events(tmp_path: Path):
    out_file = tmp_path / "late.jsonl"
    before = datetime.now(UTC)
    sent = run_simulation(
        mode="late_events",
        total_messages=200,
        rate=2000.0,
        dry_run=True,
        output_path=out_file,
        seed=22,
    )
    assert sent == 200
    late_count = 0
    for line in out_file.read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        evt_dt = _parse_utc(rec["raw_event_time"])
        if before - evt_dt >= timedelta(seconds=9):
            late_count += 1
    assert late_count > 20


def test_simulator_mode_boundary_faults_and_validator(tmp_path: Path):
    out_file = tmp_path / "faults.jsonl"
    sent = run_simulation(
        mode="boundary_faults",
        total_messages=240,
        rate=2000.0,
        dry_run=True,
        output_path=out_file,
        seed=33,
    )
    assert sent == 240

    validator = ContractValidator()
    append_time = datetime.now(UTC) + timedelta(seconds=2)
    error_codes = set()
    valid_uuids = []
    for line in out_file.read_text(encoding="utf-8").splitlines():
        ok, err, parsed = validator.validate(line, append_time)
        if ok:
            valid_uuids.append(parsed["event_uuid"])
        else:
            error_codes.add(err)

    assert "MALFORMED_JSON" in error_codes
    assert "MISSING_REQUIRED_FIELDS" in error_codes
    assert "SCHEMA_VALIDATION_FAILED" in error_codes
    assert "UNKNOWN_CELL_ID" in error_codes
    assert "OUT_OF_BOUNDS_TIMESTAMP" in error_codes
    assert len(valid_uuids) > len(set(valid_uuids))  # duplicate UUIDs injected


def test_simulator_mode_silence_gap_96h(tmp_path: Path):
    out_file = tmp_path / "gap96h.jsonl"
    sent = run_simulation(
        mode="silence_gap_96h",
        total_messages=20,
        rate=2000.0,
        gap_hours=96.0,
        dry_run=True,
        output_path=out_file,
        seed=44,
    )
    assert sent == 20
    lines = out_file.read_text(encoding="utf-8").splitlines()
    times = [_parse_utc(json.loads(line)["raw_event_time"]) for line in lines]
    max_gap = max((times[i] - times[i - 1]).total_seconds() for i in range(1, len(times)))
    assert max_gap >= 95.0 * 3600.0


def test_simulator_mode_utc7_rollover(tmp_path: Path):
    out_file = tmp_path / "utc7_rollover.jsonl"
    sent = run_simulation(
        mode="utc7_rollover",
        total_messages=20,
        rate=2000.0,
        rollover_date_utc7="2026-12-18",
        dry_run=True,
        output_path=out_file,
        seed=55,
    )
    assert sent == 20
    schema = _load_telemetry_schema()
    vn_tz = timezone(timedelta(hours=7))
    dates_vn: list[str] = []
    dry_emergency_count = 0
    for line in out_file.read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        jsonschema.validate(instance=rec, schema=schema)
        dt_vn = _parse_utc(rec["raw_event_time"]).astimezone(vn_tz)
        dates_vn.append(dt_vn.strftime("%Y-%m-%d"))
        if rec["VWC"] < 0.18:
            dry_emergency_count += 1

    assert "2026-12-17" in dates_vn
    assert "2026-12-18" in dates_vn
    assert dry_emergency_count >= 4


def test_simulator_mode_sensor_conflicts(tmp_path: Path):
    out_file = tmp_path / "conflicts.jsonl"
    sent = run_simulation(
        mode="sensor_conflicts",
        total_messages=10,
        rate=2000.0,
        dry_run=True,
        output_path=out_file,
        seed=66,
    )
    assert sent == 10
    schema = _load_telemetry_schema()
    hashes_by_uuid: dict[str, set[str]] = defaultdict(set)
    for line in out_file.read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        jsonschema.validate(instance=rec, schema=schema)
        payload_hash = hashlib.sha256(line.encode("utf-8")).hexdigest()
        hashes_by_uuid[rec["event_uuid"]].add(payload_hash)

    assert len(hashes_by_uuid) == 5
    assert all(len(hashes) == 2 for hashes in hashes_by_uuid.values())
