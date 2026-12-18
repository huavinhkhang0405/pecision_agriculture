#!/usr/bin/env python3
"""PoC P6 Verification Suite: 20 Concurrent Maintenance Cycles + Gold Delta Time-Travel Restore.

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    python3 v4/tests/poc/test_p6_maint_timetravel.py
    pytest -q v4/tests/poc/test_p6_maint_timetravel.py
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from v4.tests.poc._poc_helpers import (
    DEFAULT_SPARK_DRIVER_CONTAINER,
    DEFAULT_TELEMETRY_TOPIC,
    EVIDENCE_DIR_S3,
    EXPECTED_CONTAINERS,
    SPARK_WORKER_CONTAINERS,
    PersistentKafkaProducer,
    assert_no_oom_killed,
    build_telemetry_payload,
    check_spark_driver_active,
    compute_percentiles,
    get_spark_checkpoint_offsets,
    get_topic_offsets,
    pg_query_rows,
    run_cmd,
    sample_docker_stats,
    trigger_maint_command_sigusr1,
    update_peak_ram,
    utc_now_iso,
    wait_for_streaming_queries_ready,
    write_evidence_report,
)

DEFAULT_MAINT_CYCLES = int(os.getenv("POC_P6_MAINT_CYCLES", "20"))
DEFAULT_STEADY_RATE = float(os.getenv("POC_P6_STEADY_RATE", "50.0"))
DEFAULT_P95_MAX_MS = float(os.getenv("POC_P6_P95_MAX_MS", "5000.0"))
DEFAULT_WORKER_RAM_MAX_PCT = float(os.getenv("POC_P6_WORKER_RAM_MAX_PCT", "85.0"))
DEFAULT_RESTORE_MAX_SEC = float(os.getenv("POC_P6_RESTORE_MAX_SEC", "10.0"))
DEFAULT_SETTLE_TIMEOUT_SEC = float(os.getenv("POC_P6_SETTLE_TIMEOUT_SEC", "120.0"))
DEFAULT_GOLD_SUMMARY_PATH = os.getenv(
    "POC_P6_GOLD_SUMMARY_PATH",
    "/data/lakehouse/gold/gold_daily_summary",
)
DEFAULT_SILVER_PATH = os.getenv(
    "POC_P6_SILVER_PATH",
    "/data/lakehouse/silver/telemetry_clean",
)
DEFAULT_BRONZE_PATH = os.getenv(
    "POC_P6_BRONZE_PATH",
    "/data/lakehouse/bronze/telemetry_raw",
)

_PYTEST_EVIDENCE: dict[str, Any] = {}


def _wait_for_p6_data_readiness(
    *,
    post_conflict_offsets: dict[int, int],
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    bronze_path: str = DEFAULT_BRONZE_PATH,
    silver_path: str = DEFAULT_SILVER_PATH,
    timeout_sec: float = 150.0,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
) -> dict[str, Any]:
    """Wait until Bronze & Silver Delta tables exist with Parquet files and conflict offsets committed."""
    deadline = time.monotonic() + timeout_sec
    last_state: dict[str, Any] = {}
    probe_cmd = (
        f'b_log=0; b_pq=0; s_log=0; s_pq=0; '
        f'[ -d "{bronze_path}/_delta_log" ] && b_log=1; '
        f'find "{bronze_path}" -maxdepth 3 -name "*.parquet" -type f 2>/dev/null | grep -q . && b_pq=1; '
        f'[ -d "{silver_path}/_delta_log" ] && s_log=1; '
        f'find "{silver_path}" -maxdepth 3 -name "*.parquet" -type f 2>/dev/null | grep -q . && s_pq=1; '
        f'echo "$b_log:$b_pq:$s_log:$s_pq"'
    )

    while time.monotonic() < deadline:
        ckpt_offsets = get_spark_checkpoint_offsets("q2_bronze", topic=topic)
        offsets_ready = bool(post_conflict_offsets) and all(
            ckpt_offsets.get(p, 0) >= end_off for p, end_off in post_conflict_offsets.items()
        )
        raw = run_cmd(["docker", "exec", driver_container, "sh", "-c", probe_cmd], check=False)
        parts = raw.strip().split(":")
        tables_ready = len(parts) == 4 and all(part == "1" for part in parts)
        last_state = {
            "offsets_ready": offsets_ready,
            "q2_offsets": ckpt_offsets,
            "expected_offsets": post_conflict_offsets,
            "tables_flags": raw.strip(),
        }
        if offsets_ready and tables_ready:
            return last_state
        time.sleep(2.0)

    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for Bronze/Silver readiness barrier: {last_state}"
    )


def _wait_for_uuids_in_pg(
    uuids: list[str],
    timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> list[dict[str, Any]]:
    if not uuids:
        return []
    in_clause = ", ".join(f"'{u}'::uuid" for u in uuids)
    sql = f"""
        SELECT event_uuid::text AS event_uuid, created_at
        FROM realtime_decisions
        WHERE event_uuid IN ({in_clause})
    """
    deadline = time.monotonic() + timeout_sec
    rows: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        rows = pg_query_rows(sql)
        seen = {str(r["event_uuid"]) for r in rows}
        if len(seen) >= len(uuids):
            return rows
        time.sleep(1.5)
    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for {len(uuids)} UUIDs in PostgreSQL; "
        f"observed {len({str(r['event_uuid']) for r in rows})}"
    )


def _inject_sensor_conflicts(
    *,
    pairs: int = 6,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> list[str]:
    """Emit pairs of messages sharing `event_uuid` with different payloads for conflict detection."""
    now_utc = datetime.now(UTC)
    messages: list[tuple[str, str]] = []
    conflict_uuids: list[str] = []
    run_id = f"poc_p6_conflict_{int(time.time())}"

    for idx in range(pairs):
        station_id = f"STN_{450 + idx:03d}"
        cell_id = f"CELL_{idx % 42:03d}"
        ev_uuid = str(uuid.uuid4())
        conflict_uuids.append(ev_uuid)

        p1 = build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=now_utc,
            ec_w=0.65,
            vwc=0.31,
            rain_flag=False,
            event_uuid=ev_uuid,
            sequence=1,
            run_id=run_id,
            source="SIMULATOR_V4",
        )
        p2 = build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=now_utc,
            ec_w=1.45,
            vwc=0.25,
            rain_flag=False,
            event_uuid=ev_uuid,
            sequence=2,
            run_id=run_id,
            source="SIMULATOR_V4",
        )
        messages.append((station_id, json.dumps(p1, separators=(",", ":"))))
        messages.append((station_id, json.dumps(p2, separators=(",", ":"))))

    with PersistentKafkaProducer(topic=topic) as producer:
        producer.send_batch(messages)
    return conflict_uuids


def run_p6_part_a_parallel_maint_20_cycles(
    *,
    cycles: int = DEFAULT_MAINT_CYCLES,
    rate: float = DEFAULT_STEADY_RATE,
    p95_max_ms: float = DEFAULT_P95_MAX_MS,
    worker_ram_max_pct: float = DEFAULT_WORKER_RAM_MAX_PCT,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Part A: Run 20 consecutive maint cycles concurrently with 50 msg/s steady stream."""
    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    app_before = check_spark_driver_active()
    app_id_before = str(app_before["app"].get("id", ""))
    wait_for_streaming_queries_ready(
        queries=("q1_fast", "q2_bronze", "q3_silver"),
        require_commits=True,
        timeout_sec=settle_timeout_sec,
    )

    conflict_uuids = _inject_sensor_conflicts(pairs=6, topic=topic)
    post_conflict_offsets = get_topic_offsets(topic=topic, time_spec="-1")

    stop_event = threading.Event()
    record_latency_event = threading.Event()
    sent_lock = threading.Lock()
    measured_sent_epoch: dict[str, float] = {}
    producer_errors: list[str] = []
    run_id = f"poc_p6_a_{int(time.time())}"
    msgs_per_sec = max(1, round(rate))

    def _background_steady_stream() -> None:
        seq = 0
        try:
            with PersistentKafkaProducer(topic=topic) as producer:
                while not stop_event.is_set():
                    tick_start = time.monotonic()
                    now_utc = datetime.now(UTC)
                    now_epoch = now_utc.timestamp()
                    batch: list[tuple[str, str]] = []
                    tick_uuids: list[str] = []
                    for _ in range(msgs_per_sec):
                        seq += 1
                        stn_num = ((seq - 1) % 440) + 1
                        cell_num = (seq - 1) % 42
                        stn_id = f"STN_{stn_num:03d}"
                        ev_uuid = str(uuid.uuid4())
                        payload = build_telemetry_payload(
                            station_id=stn_id,
                            cell_id=f"CELL_{cell_num:03d}",
                            raw_event_time=now_utc,
                            ec_w=0.9,
                            vwc=0.31,
                            rain_flag=False,
                            event_uuid=ev_uuid,
                            sequence=seq,
                            run_id=run_id,
                            source="SIMULATOR_V4",
                        )
                        batch.append((stn_id, json.dumps(payload, separators=(",", ":"))))
                        tick_uuids.append(ev_uuid)

                    producer.send_batch(batch)
                    # Record latency strictly during the 20 concurrent maintenance cycles.
                    if record_latency_event.is_set():
                        with sent_lock:
                            for uid in tick_uuids:
                                measured_sent_epoch[uid] = now_epoch

                    elapsed = time.monotonic() - tick_start
                    if elapsed < 1.0:
                        stop_event.wait(1.0 - elapsed)
        except Exception as exc:  # noqa: BLE001  # pragma: no cover - live Docker thread safeguard
            producer_errors.append(repr(exc))

    bg_thread = threading.Thread(target=_background_steady_stream, name="p6-steady-bg", daemon=True)
    bg_thread.start()

    cycle_summaries: list[dict[str, Any]] = []
    peak_ram: dict[str, dict[str, Any]] = {}
    stopped_queries_observed = 0
    operation_counts = {
        "optimize_cycles": 0,
        "delete_cycles": 0,
        "vacuum_cycles": 0,
        "gold_daily_summary_cycles": 0,
        "sensor_conflicts_cycles": 0,
        "pg_partitions_cycles": 0,
    }

    try:
        readiness = _wait_for_p6_data_readiness(
            post_conflict_offsets=post_conflict_offsets,
            topic=topic,
            timeout_sec=max(settle_timeout_sec, 150.0),
        )
        record_latency_event.set()
        for cycle_idx in range(1, cycles + 1):
            run_vacuum = cycle_idx in (1, 10, cycles)
            delete_before_date = (
                (datetime.now(UTC) - timedelta(days=7)).strftime("%Y-%m-%d")
                if run_vacuum
                else None
            )
            cycle_timeout = max(settle_timeout_sec, 240.0) if run_vacuum else settle_timeout_sec
            cycle_started = time.monotonic()
            status_payload = trigger_maint_command_sigusr1(
                {
                    "action": "maint_cycle",
                    "cycle_index": cycle_idx,
                    "run_optimize": True,
                    "run_vacuum": run_vacuum,
                    "delete_before_date": delete_before_date,
                },
                timeout_sec=cycle_timeout,
                driver_container=DEFAULT_SPARK_DRIVER_CONTAINER,
            )
            cycle_elapsed_sec = round(time.monotonic() - cycle_started, 3)
            maint_info = status_payload.get("maint", {})
            if maint_info.get("status") != "ok":
                raise AssertionError(f"Cycle {cycle_idx}: maint failed: {maint_info}")
            if str(maint_info.get("maint_shuffle_partitions")) != "32":
                raise AssertionError(
                    f"Cycle {cycle_idx}: expected maint_shuffle_partitions=32, got {maint_info}"
                )
            if str(maint_info.get("main_shuffle_partitions")) != "4":
                raise AssertionError(
                    f"Cycle {cycle_idx}: main session shuffle.partitions mutated: {maint_info}"
                )

            active_queries = status_payload.get("active_queries", {})
            for qname in ("q1_fast_path", "q2_bronze_dlq", "q3_silver"):
                if not active_queries.get(qname, False):
                    stopped_queries_observed += 1
                    raise AssertionError(
                        f"Cycle {cycle_idx}: streaming query {qname} stopped: {active_queries}"
                    )

            tables_info = maint_info.get("tables", {})
            ops = tables_info.get("operations", {})
            if ops.get("optimize_ran"):
                operation_counts["optimize_cycles"] += 1
            if ops.get("delete_ran"):
                operation_counts["delete_cycles"] += 1
            if ops.get("vacuum_ran"):
                operation_counts["vacuum_cycles"] += 1
            if ops.get("gold_daily_summary_ran"):
                operation_counts["gold_daily_summary_cycles"] += 1
            if ops.get("sensor_conflicts_ran"):
                operation_counts["sensor_conflicts_cycles"] += 1
            if ops.get("pg_partitions_ran"):
                operation_counts["pg_partitions_cycles"] += 1

            stats = sample_docker_stats(EXPECTED_CONTAINERS)
            update_peak_ram(peak_ram, stats)
            cycle_summaries.append(
                {
                    "cycle": cycle_idx,
                    "elapsed_seconds": cycle_elapsed_sec,
                    "completed_at_utc": status_payload.get("completed_at_utc"),
                    "tables": tables_info,
                    "active_queries": active_queries,
                }
            )
    finally:
        record_latency_event.clear()
        stop_event.set()
        bg_thread.join(timeout=15.0)

    if producer_errors:
        raise AssertionError(f"Background telemetry producer errored: {producer_errors}")

    with sent_lock:
        all_measured_uuids = list(measured_sent_epoch.keys())
        sent_snapshot = dict(measured_sent_epoch)

    if not all_measured_uuids:
        raise AssertionError("No post-warmup background telemetry messages were recorded")

    sample_step = max(1, len(all_measured_uuids) // 1000)
    sampled_uuids = all_measured_uuids[::sample_step][:1000]
    pg_rows = _wait_for_uuids_in_pg(sampled_uuids, timeout_sec=settle_timeout_sec)

    latencies_ms: list[float] = []
    for row in pg_rows:
        uid = str(row["event_uuid"])
        sent_ep = sent_snapshot.get(uid)
        created_raw = row.get("created_at")
        if sent_ep is None or not created_raw:
            continue
        created_dt = datetime.fromisoformat(str(created_raw)).astimezone(UTC)
        latencies_ms.append(max(0.0, (created_dt.timestamp() - sent_ep) * 1000.0))

    latency_stats = compute_percentiles(latencies_ms)
    if latency_stats["p95"] >= p95_max_ms:
        raise AssertionError(
            f"PoC P6 Part A failed: concurrent Q1 p95={latency_stats['p95']}ms >= {p95_max_ms}ms"
        )

    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    for worker_name in SPARK_WORKER_CONTAINERS:
        worker_peak = peak_ram.get(worker_name)
        if worker_peak and float(worker_peak["peak_pct"]) >= worker_ram_max_pct:
            raise AssertionError(
                f"Worker {worker_name} peak RAM {worker_peak['peak_pct']}% >= {worker_ram_max_pct}%"
            )

    last_tables = cycle_summaries[-1].get("tables", {})
    gold_rows = int(last_tables.get("gold_daily_summary", {}).get("rows", 0))
    conflicts_count = int(last_tables.get("sensor_conflicts", {}).get("conflicts", 0))
    if gold_rows <= 0:
        raise AssertionError(f"Expected gold_daily_summary rows > 0, got {last_tables}")
    if conflicts_count <= 0:
        raise AssertionError(
            f"Expected sensor_conflicts > 0 after injecting {len(conflict_uuids)} pairs, "
            f"got {last_tables}"
        )

    app_after = check_spark_driver_active()
    if str(app_after["app"].get("id", "")) != app_id_before:
        raise AssertionError("Spark streaming application restarted during maintenance cycles")

    return {
        "passed": True,
        "cycles_completed": len(cycle_summaries),
        "stopped_queries_observed": stopped_queries_observed,
        "readiness_barrier": readiness,
        "operation_counts": operation_counts,
        "cycle_durations_sec": [c["elapsed_seconds"] for c in cycle_summaries],
        "conflict_pairs_injected": len(conflict_uuids),
        "gold_daily_summary_rows": gold_rows,
        "sensor_conflicts_detected": conflicts_count,
        "p95_threshold_ms": p95_max_ms,
        "q1_concurrent_latency_ms": latency_stats,
        "worker_ram_max_pct": worker_ram_max_pct,
        "peak_ram": peak_ram,
    }


def run_p6_part_b_gold_time_travel_restore(
    *,
    gold_path: str = DEFAULT_GOLD_SUMMARY_PATH,
    silver_path: str = DEFAULT_SILVER_PATH,
    restore_max_sec: float = DEFAULT_RESTORE_MAX_SEC,
    timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Part B: Corrupt Gold Delta table and verify Time-Travel RESTORE TO VERSION < 10s in-session."""
    status_payload = trigger_maint_command_sigusr1(
        {
            "action": "restore_gold_test",
            "gold_path": gold_path,
            "silver_path": silver_path,
        },
        timeout_sec=timeout_sec,
        driver_container=DEFAULT_SPARK_DRIVER_CONTAINER,
    )
    maint_info = status_payload.get("maint", {})
    if maint_info.get("status") != "ok":
        raise AssertionError(f"In-session Time-Travel command failed: {maint_info}")
    if str(maint_info.get("maint_shuffle_partitions")) != "32":
        raise AssertionError(f"Expected maint_shuffle_partitions=32, got {maint_info}")
    if str(maint_info.get("main_shuffle_partitions")) != "4":
        raise AssertionError(f"Main session shuffle.partitions mutated: {maint_info}")

    active_queries = status_payload.get("active_queries", {})
    for qname in ("q1_fast_path", "q2_bronze_dlq", "q3_silver"):
        if not active_queries.get(qname, False):
            raise AssertionError(
                f"Streaming query {qname} stopped during Time-Travel restore: {active_queries}"
            )

    parsed = maint_info.get("time_travel")
    if parsed is None:
        raise AssertionError(f"Missing time_travel result in maint_status.json: {maint_info}")
    if not isinstance(parsed, dict):
        raise TypeError(f"Expected dict for time_travel result, got {type(parsed).__name__}")

    r0 = int(parsed["r0"])
    r1 = int(parsed["r1"])
    restored = parsed["restored"]
    restored_rows = int(restored["restored_rows"])
    elapsed_sec = float(restored["elapsed_seconds"])

    if r1 >= r0:
        raise AssertionError(f"Expected bad delete to reduce rows (< {r0}), got {r1}")
    if restored_rows != r0:
        raise AssertionError(
            f"Time-Travel restore mismatch: expected {r0} rows, got {restored_rows}"
        )
    if elapsed_sec >= restore_max_sec:
        raise AssertionError(
            f"Time-Travel restore took {elapsed_sec}s >= {restore_max_sec}s SLA"
        )

    check_spark_driver_active()
    wait_for_streaming_queries_ready(
        queries=("q1_fast", "q2_bronze", "q3_silver"),
        require_commits=True,
        timeout_sec=30.0,
    )
    oom_status = assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)

    return {
        "passed": True,
        "in_session_reuse": True,
        "v0": parsed["v0"],
        "r0": r0,
        "v1": parsed["v1"],
        "r1_after_bad_delete": r1,
        "restored_version": restored["restored_version"],
        "restored_rows": restored_rows,
        "elapsed_seconds": elapsed_sec,
        "restore_max_sec": restore_max_sec,
        "active_queries": active_queries,
        "containers": oom_status,
    }


def _persist_p6_evidence() -> Path:
    part_a = _PYTEST_EVIDENCE.get("part_a_parallel_maint_20_cycles")
    part_b = _PYTEST_EVIDENCE.get("part_b_gold_time_travel_restore")
    overall_passed = bool(
        (part_a is not None and part_a.get("passed"))
        and (part_b is not None and part_b.get("passed"))
    )
    report: dict[str, Any] = {
        "passed": overall_passed,
        "completed_at_utc": utc_now_iso(),
    }
    if part_a is not None:
        report["part_a_parallel_maint_20_cycles"] = part_a
    if part_b is not None:
        report["part_b_gold_time_travel_restore"] = part_b
    return write_evidence_report(
        "p6_maint_timetravel",
        report,
        evidence_dir=EVIDENCE_DIR_S3,
    )


def run_all_p6() -> dict[str, Any]:
    part_a = run_p6_part_a_parallel_maint_20_cycles()
    part_b = run_p6_part_b_gold_time_travel_restore()
    _PYTEST_EVIDENCE["part_a_parallel_maint_20_cycles"] = part_a
    _PYTEST_EVIDENCE["part_b_gold_time_travel_restore"] = part_b
    evidence_path = _persist_p6_evidence()
    print(f"[PoC P6] Evidence written to {evidence_path}")
    return json.loads(evidence_path.read_text(encoding="utf-8"))


def test_p6_part_a_parallel_maint_20_cycles_no_q1_latency_spike() -> None:
    """Pytest: 20 concurrent maint cycles + sensor_conflicts + gold_daily_summary + Q1 p95 < 5s."""
    res = run_p6_part_a_parallel_maint_20_cycles()
    _PYTEST_EVIDENCE["part_a_parallel_maint_20_cycles"] = res
    _persist_p6_evidence()
    assert res["passed"] is True
    assert res["cycles_completed"] == DEFAULT_MAINT_CYCLES
    assert res["stopped_queries_observed"] == 0
    assert res["q1_concurrent_latency_ms"]["p95"] < DEFAULT_P95_MAX_MS


def test_p6_part_b_gold_time_travel_restore_under_10s() -> None:
    """Pytest: Gold Delta Time-Travel RESTORE TO VERSION restores 100% rows in < 10s."""
    res = run_p6_part_b_gold_time_travel_restore()
    _PYTEST_EVIDENCE["part_b_gold_time_travel_restore"] = res
    _persist_p6_evidence()
    assert res["passed"] is True
    assert res["restored_rows"] == res["r0"]
    assert res["elapsed_seconds"] < DEFAULT_RESTORE_MAX_SEC


def main() -> int:
    report = run_all_p6()
    print(json.dumps(report, indent=2))
    print("POC P6 PASSED: 20 concurrent maint cycles & Gold Delta Time-Travel <10s verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
