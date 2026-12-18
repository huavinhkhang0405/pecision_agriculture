"""Unit tests for Q1 PostgreSQL persistence without Spark or PostgreSQL."""

from __future__ import annotations

import re
import sys
from types import ModuleType
from typing import Any

from v4.src.streaming.q1_fast_path import _write_batch_to_postgres


class _Cursor:
    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _Connection:
    def __init__(self) -> None:
        self.closed = False

    def __enter__(self) -> "_Connection":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _Cursor:
        return _Cursor()

    def close(self) -> None:
        self.closed = True


class _BatchRow:
    def __init__(self, data: dict[str, Any]) -> None:
        self.data = data

    def asDict(self, recursive: bool = False) -> dict[str, Any]:
        return self.data


class _Batch:
    class _RDD:
        @staticmethod
        def isEmpty() -> bool:
            return False

    rdd = _RDD()

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = [_BatchRow(row) for row in rows]

    def collect(self) -> list[_BatchRow]:
        return self.rows


def _insert_columns(query: str, table: str) -> tuple[str, ...]:
    match = re.search(
        rf"INSERT INTO {table}\s*\((.*?)\)\s*VALUES",
        query,
        flags=re.IGNORECASE | re.DOTALL,
    )
    assert match is not None
    return tuple(re.findall(r"[a-z_][a-z_0-9]*", match.group(1), flags=re.IGNORECASE))


def test_postgres_writes_match_serving_schema_and_exclude_late_status(
    monkeypatch: Any,
) -> None:
    calls: list[tuple[str, list[tuple[Any, ...]], str | None]] = []
    connection = _Connection()
    psycopg2 = ModuleType("psycopg2")
    psycopg2.connect = lambda dsn: connection  # type: ignore[attr-defined]
    extras = ModuleType("psycopg2.extras")

    def execute_values(
        cursor: _Cursor,
        query: str,
        values: list[tuple[Any, ...]],
        template: str | None = None,
    ) -> None:
        calls.append((query, values, template))

    extras.execute_values = execute_values  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)

    rows = [
        {
            "event_uuid": "b9c9b8b7-3f52-42e5-b693-cd4c82d3fe1a",
            "station_id": "STN_001",
            "raw_event_time": "2026-12-16T00:00:10Z",
            "kafka_partition": 1,
            "kafka_offset": 4,
            "raw_command": "ON",
            "decision_reason": "DEBOUNCE_ON",
            "ec_w": 1.1,
            "ec_e_72h": 1.2,
            "vwc": 0.25,
            "ignored_late": False,
        },
        {
            "event_uuid": "49e3bb84-aec7-48f6-8ca1-6f7a39508b4e",
            "station_id": "STN_001",
            "raw_event_time": "2026-12-16T00:00:09Z",
            "kafka_partition": 1,
            "kafka_offset": 99,
            "raw_command": "OFF",
            "decision_reason": "IGNORED_LATE_EVENT",
            "ec_w": 3.2,
            "ec_e_72h": 1.2,
            "vwc": 0.45,
            "ignored_late": True,
        },
    ]

    _write_batch_to_postgres(_Batch(rows), batch_id=7, pg_dsn="postgresql://test")

    assert connection.closed
    assert len(calls) == 2
    decision_query, decision_values, _ = calls[0]
    assert _insert_columns(decision_query, "realtime_decisions") == (
        "event_uuid",
        "station_id",
        "event_time",
        "decision",
        "valve_status",
        "ec_w",
        "ec_e_72h",
        "vwc",
        "reason_code",
    )
    assert "ON CONFLICT (event_uuid, event_time) DO NOTHING" in decision_query
    assert len(decision_values) == 2

    status_query, status_values, template = calls[1]
    assert _insert_columns(status_query, "station_current_status") == (
        "station_id",
        "last_event_time",
        "decision",
        "valve_status",
        "ec_w",
        "ec_e_72h",
        "vwc",
        "updated_at",
    )
    assert len(status_values) == 1
    assert status_values[0][0] == "STN_001"
    assert status_values[0][2:4] == ("ON", "ON")
    assert template == "(%s, %s, %s, %s, %s, %s, %s, NOW())"


def test_postgres_skips_empty_status_upsert_for_late_only_batch(monkeypatch: Any) -> None:
    calls: list[str] = []
    connection = _Connection()
    psycopg2 = ModuleType("psycopg2")
    psycopg2.connect = lambda dsn: connection  # type: ignore[attr-defined]
    extras = ModuleType("psycopg2.extras")

    def execute_values(
        cursor: _Cursor,
        query: str,
        values: list[tuple[Any, ...]],
        template: str | None = None,
    ) -> None:
        calls.append(query)

    extras.execute_values = execute_values  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)

    _write_batch_to_postgres(
        _Batch(
            [
                {
                    "event_uuid": "49e3bb84-aec7-48f6-8ca1-6f7a39508b4e",
                    "station_id": "STN_001",
                    "raw_event_time": "2026-12-16T00:00:09Z",
                    "kafka_partition": 1,
                    "kafka_offset": 99,
                    "raw_command": "OFF",
                    "decision_reason": "IGNORED_LATE_EVENT",
                    "ec_w": 3.2,
                    "ec_e_72h": 1.2,
                    "vwc": 0.45,
                    "ignored_late": True,
                }
            ]
        ),
        batch_id=8,
        pg_dsn="postgresql://test",
    )

    assert connection.closed
    assert len(calls) == 1
    assert "INSERT INTO realtime_decisions" in calls[0]
