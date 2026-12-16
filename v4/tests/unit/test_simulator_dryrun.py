"""Unit tests cho IoT Telemetry Simulator `--dry-run` (V4.0 - An Giang & Đồng Tháp)."""

import json
from pathlib import Path
import sys
import uuid

import jsonschema

V4_ROOT = Path(__file__).resolve().parents[2]
if str(V4_ROOT) not in sys.path:
    sys.path.insert(0, str(V4_ROOT))

from src.simulator.kafka_telemetry_sim import load_station_states, main, run_simulation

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
