#!/usr/bin/env python3
"""PoC P2 Verification Script: Burst Backlog Injection, Consumer Lag Drain & RAM Guard.

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    POC_P2_BURST_SIZE=60000 python3 v4/tests/poc/test_p2_burst_lag.py
    pytest -q v4/tests/poc/test_p2_burst_lag.py
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from v4.tests.poc._poc_helpers import (
    DEFAULT_TELEMETRY_TOPIC,
    EXPECTED_CONTAINERS,
    SPARK_WORKER_CONTAINERS,
    assert_no_oom_killed,
    build_telemetry_payload,
    check_host_disk_free_gb,
    check_spark_driver_active,
    get_kafka_consumer_lag,
    pg_query_rows,
    produce_kafka_messages,
    sample_docker_stats,
    update_peak_ram,
    utc_now_iso,
    write_evidence_report,
)

DEFAULT_BURST_SIZE = int(os.getenv("POC_P2_BURST_SIZE", "60000"))
DEFAULT_STEADY_RATE = float(os.getenv("POC_P2_STEADY_RATE", "50.0"))
DEFAULT_DRAIN_TIMEOUT_SEC = float(os.getenv("POC_P2_DRAIN_TIMEOUT_SEC", "300.0"))
DEFAULT_POLL_INTERVAL_SEC = float(os.getenv("POC_P2_POLL_INTERVAL_SEC", "5.0"))
DEFAULT_MAX_WORKER_RAM_PCT = float(os.getenv("POC_P2_MAX_WORKER_RAM_PCT", "85.0"))
DEFAULT_STATION_COUNT = int(os.getenv("POC_P2_STATION_COUNT", "500"))
DEFAULT_CELL_COUNT = int(os.getenv("POC_P2_CELL_COUNT", "42"))


def _build_burst_messages(
    count: int,
    run_id: str,
    *,
    station_count: int = DEFAULT_STATION_COUNT,
    cell_count: int = DEFAULT_CELL_COUNT,
) -> list[tuple[str, str]]:
    """Build `count` valid telemetry.v4 payloads spread across stations and cells."""
    now_utc = datetime.now(timezone.utc)
    messages: list[tuple[str, str]] = []
    for idx in range(count):
        stn_num = (idx % station_count) + 1
        cell_num = idx % cell_count
        station_id = f"STN_{stn_num:03d}"
        cell_id = f"CELL_{cell_num:03d}"
        ec_w = round(0.6 + ((idx % 12) * 0.1), 3)
        vwc = round(0.24 + ((idx % 15) * 0.01), 4)
        payload = build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=now_utc,
            ec_w=ec_w,
            vwc=vwc,
            rain_flag=(idx % 10 == 0),
            sequence=idx + 1,
            run_id=run_id,
            source="SIMULATOR_V4",
        )
        messages.append((station_id, json.dumps(payload, separators=(",", ":"))))
    return messages


def _steady_producer_loop(
    *,
    rate: float,
    run_id: str,
    stop_event: threading.Event,
    result_box: dict[str, Any],
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> None:
    """Emit steady background telemetry at `rate` msg/s until `stop_event` is set."""
    sent = 0
    seq = 1
    batch_size = max(1, int(round(rate)))
    try:
        while not stop_event.is_set():
            tick_start = time.monotonic()
            now_utc = datetime.now(timezone.utc)
            batch: list[tuple[str, str]] = []
            for _ in range(batch_size):
                stn_num = ((seq - 1) % DEFAULT_STATION_COUNT) + 1
                cell_num = (seq - 1) % DEFAULT_CELL_COUNT
                station_id = f"STN_{stn_num:03d}"
                payload = build_telemetry_payload(
                    station_id=station_id,
                    cell_id=f"CELL_{cell_num:03d}",
                    raw_event_time=now_utc,
                    ec_w=0.95,
                    vwc=0.31,
                    rain_flag=False,
                    sequence=seq,
                    run_id=f"{run_id}_steady",
                    source="SIMULATOR_V4",
                )
                batch.append((station_id, json.dumps(payload, separators=(",", ":"))))
                seq += 1
            sent += produce_kafka_messages(batch, topic=topic, chunk_size=batch_size)
            elapsed = time.monotonic() - tick_start
            remaining = 1.0 - elapsed
            if remaining > 0 and not stop_event.wait(remaining):
                continue
    except Exception as exc:  # pragma: no cover - surfaced in main thread
        result_box["error"] = repr(exc)
    finally:
        result_box["steady_sent"] = sent


def _fetch_pg_progress() -> dict[str, Any]:
    """Query PostgreSQL `realtime_decisions` row count and latest `created_at`."""
    rows = pg_query_rows(
        "SELECT COUNT(*)::bigint AS total_rows, "
        "MAX(created_at) AS max_created_at "
        "FROM realtime_decisions"
    )
    row = rows[0] if rows else {}
    return {
        "total_rows": int(row.get("total_rows") or 0),
        "max_created_at": row.get("max_created_at"),
    }


def run_p2_burst_lag(
    *,
    burst_size: int = DEFAULT_BURST_SIZE,
    steady_rate: float = DEFAULT_STEADY_RATE,
    drain_timeout_sec: float = DEFAULT_DRAIN_TIMEOUT_SEC,
    poll_interval_sec: float = DEFAULT_POLL_INTERVAL_SEC,
    max_worker_ram_pct: float = DEFAULT_MAX_WORKER_RAM_PCT,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Execute PoC P2 burst + steady-load drain test and export evidence JSON."""
    if burst_size <= 0:
        raise ValueError(f"burst_size must be positive, got {burst_size}")

    run_id = f"poc_p2_{int(time.time())}"
    disk_status = check_host_disk_free_gb(min_free_gb=10.0, strict=True)
    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    spark_status = check_spark_driver_active()

    pg_baseline = _fetch_pg_progress()
    peak_ram: dict[str, dict[str, Any]] = {}
    update_peak_ram(peak_ram, sample_docker_stats(EXPECTED_CONTAINERS))

    steady_stop = threading.Event()
    steady_result: dict[str, Any] = {"steady_sent": 0, "error": None}
    steady_thread = threading.Thread(
        target=_steady_producer_loop,
        kwargs={
            "rate": steady_rate,
            "run_id": run_id,
            "stop_event": steady_stop,
            "result_box": steady_result,
            "topic": topic,
        },
        daemon=True,
    )
    steady_thread.start()

    lag_series: list[dict[str, Any]] = []
    burst_injected = 0
    burst_inject_start = time.monotonic()
    try:
        # Warm 2s of steady background traffic before dropping the burst backlog.
        time.sleep(2.0)
        burst_messages = _build_burst_messages(burst_size, run_id=run_id)
        burst_injected = produce_kafka_messages(burst_messages, topic=topic, chunk_size=5000)
        burst_inject_elapsed = round(time.monotonic() - burst_inject_start, 3)

        # Keep steady 50 msg/s load running briefly during initial drain, then stop it
        # so total Kafka consumer lag can cleanly settle to exact 0.
        steady_overlap_sec = min(15.0, max(5.0, drain_timeout_sec * 0.1))
        drain_start = time.monotonic()
        deadline = drain_start + drain_timeout_sec
        drained_to_zero = False
        pg_progress_ticks = 0
        prev_pg_rows = pg_baseline["total_rows"]

        while time.monotonic() < deadline:
            elapsed_drain = time.monotonic() - drain_start
            if not steady_stop.is_set() and elapsed_drain >= steady_overlap_sec:
                steady_stop.set()

            assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
            stats_now = sample_docker_stats(EXPECTED_CONTAINERS)
            update_peak_ram(peak_ram, stats_now)

            lag_info = get_kafka_consumer_lag(topic=topic, checkpoint_subdir="q1_fast")
            pg_now = _fetch_pg_progress()
            if pg_now["total_rows"] > prev_pg_rows:
                pg_progress_ticks += 1
                prev_pg_rows = pg_now["total_rows"]

            worker_ram = {
                s["name"]: s["mem_pct"]
                for s in stats_now
                if s["name"] in SPARK_WORKER_CONTAINERS
            }
            lag_series.append(
                {
                    "timestamp_utc": lag_info["timestamp_utc"],
                    "elapsed_sec": round(elapsed_drain, 2),
                    "total_lag": lag_info["total_lag"],
                    "per_partition_lag": lag_info["per_partition_lag"],
                    "pg_total_rows": pg_now["total_rows"],
                    "worker_ram_pct": worker_ram,
                }
            )

            if steady_stop.is_set() and lag_info["total_lag"] == 0:
                drained_to_zero = True
                break

            time.sleep(poll_interval_sec)
    finally:
        steady_stop.set()
        steady_thread.join(timeout=10.0)

    if steady_result.get("error"):
        raise RuntimeError(f"Steady background producer failed: {steady_result['error']}")

    drain_duration_sec = round(time.monotonic() - drain_start, 3)
    pg_final = _fetch_pg_progress()
    pg_rows_added = pg_final["total_rows"] - pg_baseline["total_rows"]

    worker_peaks_pct = {
        name: peak_ram[name]["peak_pct"]
        for name in SPARK_WORKER_CONTAINERS
        if name in peak_ram
    }
    workers_under_cap = all(pct < max_worker_ram_pct for pct in worker_peaks_pct.values())
    oom_results = assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)

    assertions = {
        "lag_drained_to_zero": drained_to_zero,
        "drain_within_timeout": drain_duration_sec < drain_timeout_sec,
        "no_oom_killed": all(not c["oom_killed"] for c in oom_results),
        "workers_ram_under_85_pct": workers_under_cap,
        "q1_postgres_progressed": pg_rows_added > 0 and pg_progress_ticks > 0,
    }
    passed = all(assertions.values())

    report = {
        "run_id": run_id,
        "started_at_utc": utc_now_iso(),
        "passed": passed,
        "assertions": assertions,
        "config": {
            "topic": topic,
            "burst_size": burst_size,
            "steady_rate_msg_per_sec": steady_rate,
            "drain_timeout_sec": drain_timeout_sec,
            "max_worker_ram_pct": max_worker_ram_pct,
        },
        "host_disk": disk_status,
        "spark_app": spark_status["app"].get("id"),
        "injection": {
            "burst_injected": burst_injected,
            "steady_injected": steady_result["steady_sent"],
            "burst_inject_duration_sec": burst_inject_elapsed,
        },
        "drain": {
            "drain_duration_sec": drain_duration_sec,
            "drained_to_zero": drained_to_zero,
            "pg_baseline_rows": pg_baseline["total_rows"],
            "pg_final_rows": pg_final["total_rows"],
            "pg_rows_added": pg_rows_added,
            "pg_progress_ticks": pg_progress_ticks,
        },
        "peak_ram_by_container": peak_ram,
        "worker_peak_ram_pct": worker_peaks_pct,
        "lag_time_series": lag_series,
    }
    evidence_path = write_evidence_report("p2_burst_lag", report)
    report["evidence_path"] = str(evidence_path)

    if not drained_to_zero:
        raise AssertionError(
            f"PoC P2 timed out after {drain_timeout_sec}s; lag did not drain to 0."
        )
    if not workers_under_cap:
        raise AssertionError(
            f"Spark worker peak RAM exceeded {max_worker_ram_pct}%: {worker_peaks_pct}"
        )
    if not assertions["q1_postgres_progressed"]:
        raise AssertionError(
            f"Q1 fast path stalled in PostgreSQL during burst drain: "
            f"pg_rows_added={pg_rows_added}, pg_progress_ticks={pg_progress_ticks}"
        )

    return report


def test_p2_burst_lag_drain() -> None:
    """Pytest entrypoint: verify 60k+ burst drains cleanly with 0 OOM and worker RAM < 85%."""
    report = run_p2_burst_lag()
    assert report["passed"] is True
    assert report["assertions"]["lag_drained_to_zero"] is True
    assert report["assertions"]["no_oom_killed"] is True
    assert report["assertions"]["workers_ram_under_85_pct"] is True
    assert report["assertions"]["q1_postgres_progressed"] is True
    assert Path(report["evidence_path"]).is_file()


def main() -> int:
    print(f"[PoC P2] Running burst lag drain (burst={DEFAULT_BURST_SIZE}, rate={DEFAULT_STEADY_RATE}/s)...")
    report = run_p2_burst_lag()
    print(json.dumps({k: v for k, v in report.items() if k != "lag_time_series"}, indent=2))
    print(
        f"POC P2 PASSED: drained in {report['drain']['drain_duration_sec']}s, "
        f"worker peaks={report['worker_peak_ram_pct']}, evidence={report['evidence_path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
