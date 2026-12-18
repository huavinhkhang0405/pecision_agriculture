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
from datetime import UTC, datetime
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
    pg_query_rows,
    run_cmd,
    sample_docker_stats,
    trigger_maint_cycle_sigusr1,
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

    # Emit an initial warmup batch and allow Q2/Q3 to ingest before launching 20 maint cycles.
    stop_event = threading.Event()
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
                    # Skip first 3 seconds of background stream as warmup.
                    if seq > msgs_per_sec * 3:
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

    try:
        # Give Q2/Q3 a brief head start so Bronze/Silver contain records on cycle 1.
        time.sleep(5.0)
        for cycle_idx in range(1, cycles + 1):
            status_payload = trigger_maint_cycle_sigusr1(
                timeout_sec=settle_timeout_sec,
                driver_container=DEFAULT_SPARK_DRIVER_CONTAINER,
            )
            maint_info = status_payload.get("maint", {})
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

            stats = sample_docker_stats(EXPECTED_CONTAINERS)
            update_peak_ram(peak_ram, stats)
            cycle_summaries.append(
                {
                    "cycle": cycle_idx,
                    "completed_at_utc": status_payload.get("completed_at_utc"),
                    "tables": maint_info.get("tables", {}),
                    "active_queries": active_queries,
                }
            )
    finally:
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
) -> dict[str, Any]:
    """Part B: Corrupt Gold Delta table and verify Time-Travel RESTORE TO VERSION < 10s."""
    script = f"""
import json
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from streaming import maint_worker

gold_path = {gold_path!r}
silver_path = {silver_path!r}

spark = (
    SparkSession.builder.appName("V4-PoC-P6-TimeTravel")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
try:
    if not DeltaTable.isDeltaTable(spark, gold_path):
        maint_worker.refresh_gold_daily_summary(spark, silver_path, gold_path)

    tbl = DeltaTable.forPath(spark, gold_path)
    v0 = int(tbl.history(5).select("version").collect()[0]["version"])
    r0 = int(spark.read.format("delta").load(gold_path).count())
    assert r0 > 0, f"Expected gold_daily_summary rows > 0 before time-travel test, got {{r0}}"

    tbl.delete("1 = 1")
    v1 = int(tbl.history(5).select("version").collect()[0]["version"])
    r1 = int(spark.read.format("delta").load(gold_path).count())

    restored = maint_worker.restore_gold_table_to_version(spark, gold_path, version=v0)
    print(
        json.dumps(
            {{
                "v0": v0,
                "r0": r0,
                "v1": v1,
                "r1": r1,
                "restored": restored,
            }}
        )
    )
finally:
    spark.stop()
""".strip()

    raw_out = run_cmd(
        [
            "docker",
            "exec",
            "-i",
            DEFAULT_SPARK_DRIVER_CONTAINER,
            "sh",
            "-c",
            (
                "cat > /tmp/v4_p6_timetravel.py && /opt/spark/bin/spark-submit "
                "--master local[1] --driver-memory 256m "
                "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
                "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
                "/tmp/v4_p6_timetravel.py; rc=$?; rm -f /tmp/v4_p6_timetravel.py; exit $rc"
            ),
        ],
        input_text=script,
    )

    parsed: dict[str, Any] | None = None
    for line in reversed(raw_out.splitlines()):
        text = line.strip()
        if text.startswith("{") and text.endswith("}"):
            parsed = json.loads(text)
            break
    if parsed is None:
        raise AssertionError(f"Failed to parse JSON output from P6 Time-Travel job: {raw_out}")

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
        "v0": parsed["v0"],
        "r0": r0,
        "v1": parsed["v1"],
        "r1_after_bad_delete": r1,
        "restored_version": restored["restored_version"],
        "restored_rows": restored_rows,
        "elapsed_seconds": elapsed_sec,
        "restore_max_sec": restore_max_sec,
        "containers": oom_status,
    }


def run_all_p6() -> dict[str, Any]:
    part_a = run_p6_part_a_parallel_maint_20_cycles()
    part_b = run_p6_part_b_gold_time_travel_restore()
    report = {
        "passed": bool(part_a["passed"] and part_b["passed"]),
        "completed_at_utc": utc_now_iso(),
        "part_a_parallel_maint_20_cycles": part_a,
        "part_b_gold_time_travel_restore": part_b,
    }
    evidence_path = write_evidence_report(
        "p6_maint_timetravel",
        report,
        evidence_dir=EVIDENCE_DIR_S3,
    )
    print(f"[PoC P6] Evidence written to {evidence_path}")
    return report


def test_p6_part_a_parallel_maint_20_cycles_no_q1_latency_spike() -> None:
    """Pytest: 20 concurrent maint cycles + sensor_conflicts + gold_daily_summary + Q1 p95 < 5s."""
    res = run_p6_part_a_parallel_maint_20_cycles()
    assert res["passed"] is True
    assert res["cycles_completed"] == DEFAULT_MAINT_CYCLES
    assert res["stopped_queries_observed"] == 0
    assert res["q1_concurrent_latency_ms"]["p95"] < DEFAULT_P95_MAX_MS


def test_p6_part_b_gold_time_travel_restore_under_10s() -> None:
    """Pytest: Gold Delta Time-Travel RESTORE TO VERSION restores 100% rows in < 10s."""
    res = run_p6_part_b_gold_time_travel_restore()
    assert res["passed"] is True
    assert res["restored_rows"] == res["r0"]
    assert res["elapsed_seconds"] < DEFAULT_RESTORE_MAX_SEC
    write_evidence_report(
        "p6_maint_timetravel",
        {"passed": True, "part_b_gold_time_travel_restore": res},
        evidence_dir=EVIDENCE_DIR_S3,
    )


def main() -> int:
    report = run_all_p6()
    print(json.dumps(report, indent=2))
    print("POC P6 PASSED: 20 concurrent maint cycles & Gold Delta Time-Travel <10s verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
