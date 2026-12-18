#!/usr/bin/env python3
"""PoC P3 Verification Script: Spark Worker SIGKILL & End-to-End Idempotency.

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    python3 v4/tests/poc/test_p3_sigkill_idempotency.py
    pytest -q v4/tests/poc/test_p3_sigkill_idempotency.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from v4.tests.poc._poc_helpers import (
    DEFAULT_TELEMETRY_TOPIC,
    EXPECTED_CONTAINERS,
    assert_no_oom_killed,
    build_telemetry_payload,
    check_spark_driver_active,
    inspect_containers_oom,
    pg_query_rows,
    produce_kafka_messages,
    run_cmd,
    sample_docker_stats,
    utc_now_iso,
    write_evidence_report,
)

DEFAULT_KILL_CONTAINER = os.getenv("POC_P3_KILL_CONTAINER", "v4-spark-worker-1")
DEFAULT_EVENT_COUNT = int(os.getenv("POC_P3_EVENT_COUNT", "100"))
DEFAULT_STEP_SECONDS = int(os.getenv("POC_P3_STEP_SECONDS", "10"))
DEFAULT_STATION_ID = os.getenv("POC_P3_STATION_ID", "STN_499")
DEFAULT_CELL_ID = os.getenv("POC_P3_CELL_ID", "CELL_041")
DEFAULT_SETTLE_TIMEOUT_SEC = float(os.getenv("POC_P3_SETTLE_TIMEOUT_SEC", "180.0"))


def _build_deterministic_sequence(
    *,
    station_id: str,
    cell_id: str,
    event_count: int,
    step_seconds: int,
    run_id: str,
) -> list[dict[str, Any]]:
    """Build a strictly monotonic deterministic sequence within Kafka [-24h, +5s] bounds.

    With VWC=0.24 (< MAD 0.28) and EC_w=1.0 (< safe max 1.5), k_on=3 transitions
    to valve_status='ON' on event #3 and stays 'ON' through event #N.
    """
    end_utc = datetime.now(timezone.utc) - timedelta(seconds=5)
    start_utc = end_utc - timedelta(seconds=(event_count - 1) * step_seconds)
    events: list[dict[str, Any]] = []
    for idx in range(event_count):
        ev_time = start_utc + timedelta(seconds=idx * step_seconds)
        ev_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}:{station_id}:{idx}"))
        payload = build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=ev_time,
            ec_w=1.0,
            vwc=0.24,
            rain_flag=False,
            event_uuid=ev_uuid,
            sequence=idx + 1,
            run_id=run_id,
            source="SIMULATOR_V4",
        )
        events.append(payload)
    return events


def _sql_uuid_list(uuids: list[str]) -> str:
    return ", ".join(f"'{u}'::uuid" for u in uuids)


def _query_decisions_for_uuids(uuids: list[str]) -> list[dict[str, Any]]:
    in_clause = _sql_uuid_list(uuids)
    return pg_query_rows(
        f"""
        SELECT
            event_uuid::text AS event_uuid,
            station_id,
            event_time,
            decision,
            valve_status,
            reason_code
        FROM realtime_decisions
        WHERE event_uuid IN ({in_clause})
        ORDER BY event_time ASC
        """
    )


def run_p3_sigkill_idempotency(
    *,
    kill_container: str = DEFAULT_KILL_CONTAINER,
    event_count: int = DEFAULT_EVENT_COUNT,
    step_seconds: int = DEFAULT_STEP_SECONDS,
    station_id: str = DEFAULT_STATION_ID,
    cell_id: str = DEFAULT_CELL_ID,
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Execute PoC P3 SIGKILL chaos test and assert zero loss and zero duplicates."""
    if event_count < 10:
        raise ValueError(f"event_count must be >= 10, got {event_count}")

    run_id = f"poc_p3_{int(time.time())}"
    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    spark_before = check_spark_driver_active()

    events = _build_deterministic_sequence(
        station_id=station_id,
        cell_id=cell_id,
        event_count=event_count,
        step_seconds=step_seconds,
        run_id=run_id,
    )
    all_uuids = [ev["event_uuid"] for ev in events]
    midpoint = event_count // 2
    first_half = [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in events[:midpoint]]
    second_half = [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in events[midpoint:]]

    # 1. Inject first half and trigger mid-microbatch SIGKILL on target worker container.
    produce_kafka_messages(first_half, topic=topic)
    time.sleep(2.0)

    sigkill_at_utc = utc_now_iso()
    run_cmd(["docker", "kill", "-s", "SIGKILL", kill_container])
    time.sleep(1.5)

    remaining_containers = [c for c in EXPECTED_CONTAINERS if c != kill_container]
    oom_during_kill = assert_no_oom_killed(remaining_containers, require_running=True)

    # 2. Inject second half while worker is down, then bring worker back online.
    produce_kafka_messages(second_half, topic=topic)
    time.sleep(3.0)

    restarted_at_utc = utc_now_iso()
    run_cmd(["docker", "start", kill_container])

    # 3. Wait for stream to catch up and persist all deterministic UUIDs.
    deadline = time.monotonic() + settle_timeout_sec
    rows: list[dict[str, Any]] = []
    unique_seen: set[str] = set()
    while time.monotonic() < deadline:
        rows = _query_decisions_for_uuids(all_uuids)
        unique_seen = {str(r["event_uuid"]) for r in rows}
        if len(unique_seen) >= event_count:
            break
        time.sleep(2.0)

    # Allow an extra 3s settle window to catch any late duplicate microbatch writes.
    time.sleep(3.0)
    rows = _query_decisions_for_uuids(all_uuids)

    counts_by_uuid: dict[str, int] = {}
    for r in rows:
        uid = str(r["event_uuid"])
        counts_by_uuid[uid] = counts_by_uuid.get(uid, 0) + 1

    duplicate_uuids = sorted(uid for uid, cnt in counts_by_uuid.items() if cnt > 1)
    missing_uuids = sorted(set(all_uuids) - set(counts_by_uuid.keys()))

    on_rows = [r for r in rows if r.get("valve_status") == "ON"]
    expected_on_events = event_count - 2  # k_on=3 -> events 1..2 OFF, events 3..N ON
    expected_total_duration_sec = event_count * step_seconds
    observed_total_duration_sec = len(rows) * step_seconds
    expected_alert_duration_sec = expected_on_events * step_seconds
    observed_alert_duration_sec = len(on_rows) * step_seconds

    status_rows = pg_query_rows(
        f"SELECT station_id, last_event_time, decision, valve_status "
        f"FROM station_current_status WHERE station_id = '{station_id}'"
    )
    station_status = status_rows[0] if status_rows else None

    oom_after = inspect_containers_oom(EXPECTED_CONTAINERS)
    any_oom_after = any(c["oom_killed"] for c in oom_after)
    all_running_after = all(c["status"] == "running" for c in oom_after)
    spark_after = check_spark_driver_active()
    stats_after = sample_docker_stats(EXPECTED_CONTAINERS)

    assertions = {
        "zero_lost_events": len(missing_uuids) == 0 and len(counts_by_uuid) == event_count,
        "zero_duplicate_rows": len(duplicate_uuids) == 0 and len(rows) == event_count,
        "exact_total_duration_match": observed_total_duration_sec == expected_total_duration_sec,
        "exact_alert_duration_match": observed_alert_duration_sec == expected_alert_duration_sec,
        "station_status_on": (
            station_status is not None and station_status.get("valve_status") == "ON"
        ),
        "no_oom_killed": (not any_oom_after) and all(not c["oom_killed"] for c in oom_during_kill),
        "all_containers_running_after": all_running_after,
        "spark_app_healthy": spark_after["active_apps"] >= 1,
    }
    passed = all(assertions.values())

    report = {
        "run_id": run_id,
        "passed": passed,
        "assertions": assertions,
        "config": {
            "kill_container": kill_container,
            "station_id": station_id,
            "cell_id": cell_id,
            "event_count": event_count,
            "step_seconds": step_seconds,
            "topic": topic,
        },
        "chaos_timeline": {
            "sigkill_at_utc": sigkill_at_utc,
            "restarted_at_utc": restarted_at_utc,
            "spark_app_before": spark_before["app"].get("id"),
            "spark_app_after": spark_after["app"].get("id"),
        },
        "idempotency_results": {
            "expected_event_count": event_count,
            "observed_total_rows": len(rows),
            "observed_unique_uuids": len(counts_by_uuid),
            "missing_uuids_count": len(missing_uuids),
            "duplicate_uuids_count": len(duplicate_uuids),
            "missing_uuids_sample": missing_uuids[:10],
            "duplicate_uuids_sample": duplicate_uuids[:10],
            "expected_total_duration_sec": expected_total_duration_sec,
            "observed_total_duration_sec": observed_total_duration_sec,
            "expected_alert_duration_sec": expected_alert_duration_sec,
            "observed_alert_duration_sec": observed_alert_duration_sec,
            "station_current_status": station_status,
        },
        "containers_after": oom_after,
        "stats_after": stats_after,
    }
    evidence_path = write_evidence_report("p3_sigkill", report)
    report["evidence_path"] = str(evidence_path)

    if not assertions["zero_lost_events"]:
        raise AssertionError(
            f"Lost events after SIGKILL: expected {event_count}, missing {len(missing_uuids)}"
        )
    if not assertions["zero_duplicate_rows"]:
        raise AssertionError(
            f"Duplicate rows detected after SIGKILL: total_rows={len(rows)}, "
            f"duplicate_uuids={duplicate_uuids[:10]}"
        )
    if not assertions["exact_total_duration_match"] or not assertions["exact_alert_duration_match"]:
        raise AssertionError(
            f"Duration mismatch: expected total={expected_total_duration_sec}s "
            f"(alert={expected_alert_duration_sec}s), got total={observed_total_duration_sec}s "
            f"(alert={observed_alert_duration_sec}s)"
        )
    if not assertions["no_oom_killed"] or not assertions["all_containers_running_after"]:
        raise AssertionError(f"Container health failure after SIGKILL recovery: {oom_after}")

    return report


def test_p3_sigkill_idempotency() -> None:
    """Pytest entrypoint: verify zero lost events and zero duplicates across worker SIGKILL."""
    report = run_p3_sigkill_idempotency()
    assert report["passed"] is True
    assert report["assertions"]["zero_lost_events"] is True
    assert report["assertions"]["zero_duplicate_rows"] is True
    assert report["assertions"]["exact_total_duration_match"] is True
    assert report["assertions"]["exact_alert_duration_match"] is True
    assert report["assertions"]["no_oom_killed"] is True
    assert Path(report["evidence_path"]).is_file()


def main() -> int:
    print(
        f"[PoC P3] Running SIGKILL idempotency test "
        f"(kill={DEFAULT_KILL_CONTAINER}, events={DEFAULT_EVENT_COUNT})..."
    )
    report = run_p3_sigkill_idempotency()
    print(json.dumps(report["idempotency_results"], indent=2))
    print(
        f"POC P3 PASSED: 0 lost, 0 duplicates, "
        f"duration={report['idempotency_results']['observed_total_duration_sec']}s, "
        f"evidence={report['evidence_path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
