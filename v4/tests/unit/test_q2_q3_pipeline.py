"""Unit tests for Q2 Bronze/DLQ routing and Q3 Silver deduplication (no Spark required)."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

from v4.src.streaming.q2_bronze_dlq import classify_bronze_and_dlq_records
from v4.src.streaming.q3_silver import dedup_silver_records, start_q3_silver


def _valid_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "cell_id": "CELL_001",
        "station_id": "STN_010",
        "event_uuid": str(uuid.uuid4()),
        "raw_event_time": "2026-12-16T06:00:00Z",
        "EC_w": 1.1,
        "VWC": 0.31,
        "rain_flag": False,
    }
    payload.update(overrides)
    return payload


def test_q2_classify_routes_valid_11col_bronze_and_all_dlq_error_codes() -> None:
    append_dt = datetime(2026, 12, 16, 6, 1, 0, tzinfo=timezone.utc)
    append_iso = append_dt.isoformat()

    valid_rec = _valid_payload()
    missing_rec = _valid_payload()
    del missing_rec["rain_flag"]

    rows = [
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 1,
            "log_append_time": append_iso,
            "raw_payload": json.dumps(valid_rec),
        },
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 2,
            "log_append_time": append_iso,
            "raw_payload": "{bad-json",
        },
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 3,
            "log_append_time": append_iso,
            "raw_payload": json.dumps(missing_rec),
        },
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 4,
            "log_append_time": append_iso,
            "raw_payload": json.dumps(_valid_payload(EC_w=-1.0)),
        },
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 5,
            "log_append_time": append_iso,
            "raw_payload": json.dumps(_valid_payload(cell_id="CELL_099")),
        },
        {
            "source_topic": "sensor_data",
            "source_partition": 0,
            "source_offset": 6,
            "log_append_time": append_iso,
            "raw_payload": json.dumps(
                _valid_payload(raw_event_time=(append_dt - timedelta(hours=25)).isoformat())
            ),
        },
    ]

    bronze_rows, dlq_rows = classify_bronze_and_dlq_records(rows)
    assert len(bronze_rows) == 1
    assert set(bronze_rows[0].keys()) == {
        "event_uuid",
        "station_id",
        "cell_id",
        "raw_event_time",
        "log_append_time",
        "ec_w",
        "vwc",
        "rain_flag",
        "source_partition",
        "source_offset",
        "raw_payload",
    }
    assert bronze_rows[0]["event_uuid"] == valid_rec["event_uuid"]

    error_codes = [d["error_code"] for d in dlq_rows]
    assert error_codes == [
        "MALFORMED_JSON",
        "MISSING_REQUIRED_FIELDS",
        "SCHEMA_VALIDATION_FAILED",
        "UNKNOWN_CELL_ID",
        "OUT_OF_BOUNDS_TIMESTAMP",
    ]


def test_q3_dedup_silver_records_removes_duplicate_event_uuids() -> None:
    u1 = str(uuid.uuid4())
    u2 = str(uuid.uuid4())
    rows = [
        {"event_uuid": u1, "station_id": "STN_001", "vwc": 0.25},
        {"event_uuid": u1, "station_id": "STN_001", "vwc": 0.26},
        {"event_uuid": u2, "station_id": "STN_002", "vwc": 0.35},
        {"event_uuid": "", "station_id": "STN_003", "vwc": 0.30},
    ]
    deduped = dedup_silver_records(rows)
    assert len(deduped) == 2
    assert [r["event_uuid"] for r in deduped] == [u1, u2]
    assert deduped[0]["vwc"] == 0.25


def test_q3_start_silver_calls_ensure_bronze_and_sets_max_bytes_per_trigger(
    monkeypatch: Any,
) -> None:
    events: list[tuple[str, Any]] = []

    class _Writer:
        def queryName(self, name: str) -> "_Writer":
            events.append(("queryName", name))
            return self

        def option(self, k: str, v: Any) -> "_Writer":
            events.append(("writer_option", (k, v)))
            return self

        def trigger(self, **kwargs: Any) -> "_Writer":
            events.append(("trigger", kwargs))
            return self

        def foreachBatch(self, fn: Any) -> "_Writer":
            events.append(("foreachBatch", callable(fn)))
            return self

        def start(self) -> str:
            return "q3_query"

    class _StreamDF:
        writeStream = _Writer()

    class _Reader:
        def format(self, fmt: str) -> "_Reader":
            events.append(("reader_format", fmt))
            return self

        def option(self, k: str, v: Any) -> "_Reader":
            events.append(("reader_option", (k, v)))
            return self

        def load(self, path: str) -> _StreamDF:
            events.append(("load", path))
            return _StreamDF()

    class _Spark:
        sparkContext = SimpleNamespace(setLocalProperty=lambda k, v: events.append(("pool", (k, v))))
        readStream = _Reader()

    monkeypatch.setattr(
        "v4.src.streaming.q3_silver.ensure_bronze_delta_table",
        lambda spark, path: events.append(("ensure_bronze", path)),
    )

    cfg = SimpleNamespace(
        bronze_path="/data/lakehouse/bronze/telemetry_raw",
        silver_path="/data/lakehouse/silver/telemetry_clean",
        checkpoints_root="/data/lakehouse/checkpoints",
        q3_trigger_interval="30 seconds",
        q3_max_bytes_per_trigger="8m",
    )
    query = start_q3_silver(_Spark(), cfg)
    assert query == "q3_query"
    assert ("ensure_bronze", cfg.bronze_path) in events
    assert ("reader_option", ("maxBytesPerTrigger", "8m")) in events
    assert ("pool", ("spark.scheduler.pool", "ingest_silver")) in events
