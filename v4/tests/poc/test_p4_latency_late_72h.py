#!/usr/bin/env python3
"""PoC P4 Verification Script: Steady-State Latency, Late Events (10-90s), 72h/96h, DLQ & Fail-Safe.

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    python3 v4/tests/poc/test_p4_latency_late_72h.py
    pytest -q v4/tests/poc/test_p4_latency_late_72h.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from v4.src.streaming.state_machine_core import StationState, process_station_batch
from v4.tests.poc._poc_helpers import (
    DEFAULT_DLQ_TOPIC,
    DEFAULT_TELEMETRY_TOPIC,
    EXPECTED_CONTAINERS,
    PersistentKafkaProducer,
    assert_no_oom_killed,
    build_telemetry_payload,
    check_spark_driver_active,
    compute_percentiles,
    get_topic_message_count,
    pg_query_rows,
    produce_kafka_messages,
    read_topic_messages,
    utc_now_iso,
    wait_for_streaming_queries_ready,
    write_evidence_report,
)

DLQ_TOPIC = os.getenv("POC_P4_DLQ_TOPIC", DEFAULT_DLQ_TOPIC)
DEFAULT_STEADY_RATE = float(os.getenv("POC_P4_STEADY_RATE", "50.0"))
DEFAULT_STEADY_DURATION_SEC = float(os.getenv("POC_P4_STEADY_DURATION_SEC", "30.0"))
DEFAULT_WARMUP_SEC = float(os.getenv("POC_P4_WARMUP_SEC", "5.0"))
DEFAULT_P95_LATENCY_MAX_MS = float(os.getenv("POC_P4_P95_MAX_MS", "5000.0"))
DEFAULT_SETTLE_TIMEOUT_SEC = float(os.getenv("POC_P4_SETTLE_TIMEOUT_SEC", "120.0"))
DEFAULT_DLQ_TIMEOUT_SEC = float(os.getenv("POC_P4_DLQ_TIMEOUT_SEC", "90.0"))
DEFAULT_STATION_COUNT = int(os.getenv("POC_P4_STATION_COUNT", "500"))
DEFAULT_CELL_COUNT = int(os.getenv("POC_P4_CELL_COUNT", "42"))


def _sql_uuid_list(uuids: list[str]) -> str:
    return ", ".join(f"'{u}'::uuid" for u in uuids)


def _wait_station_clock_clear(station_id: str, min_headroom_sec: float = 10.0) -> datetime:
    """Return a UTC anchor time safely ahead of any prior PG `last_event_time` for `station_id`."""
    rows = pg_query_rows(
        f"SELECT last_event_time FROM station_current_status WHERE station_id = '{station_id}'"
    )
    now_utc = datetime.now(timezone.utc)
    if not rows or not rows[0].get("last_event_time"):
        return now_utc

    raw_ts = str(rows[0]["last_event_time"]).replace("Z", "+00:00")
    last_dt = datetime.fromisoformat(raw_ts).astimezone(timezone.utc)
    needed_dt = last_dt + timedelta(seconds=min_headroom_sec)
    if needed_dt > now_utc:
        sleep_sec = min(15.0, (needed_dt - now_utc).total_seconds() + 0.5)
        if sleep_sec > 0:
            time.sleep(sleep_sec)
        now_utc = datetime.now(timezone.utc)
    return now_utc


def _wait_for_uuids_in_pg(
    uuids: list[str],
    timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> list[dict[str, Any]]:
    """Poll PostgreSQL `realtime_decisions` until all `uuids` appear or timeout."""
    in_clause = _sql_uuid_list(uuids)
    sql = f"""
        SELECT
            event_uuid::text AS event_uuid,
            station_id,
            event_time,
            decision,
            valve_status,
            ec_w,
            ec_e_72h,
            vwc,
            reason_code,
            created_at
        FROM realtime_decisions
        WHERE event_uuid IN ({in_clause})
        ORDER BY event_time ASC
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


def run_p4_part_a_steady_state_latency(
    *,
    rate: float = DEFAULT_STEADY_RATE,
    duration_sec: float = DEFAULT_STEADY_DURATION_SEC,
    warmup_sec: float = DEFAULT_WARMUP_SEC,
    p95_max_ms: float = DEFAULT_P95_LATENCY_MAX_MS,
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Part A: Run steady 50 msg/s stream, skip warmup, and assert latency p95 < 5000 ms."""
    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    check_spark_driver_active()

    run_id = f"poc_p4_a_{int(time.time())}"
    total_ticks = max(2, int(round(duration_sec)))
    warmup_ticks = min(total_ticks - 1, max(0, int(round(warmup_sec))))
    msgs_per_sec = max(1, int(round(rate)))

    measured_sent_epoch: dict[str, float] = {}
    warmup_count = 0

    with PersistentKafkaProducer(topic=topic) as producer:
        # Cold-start warmup barrier: settle Catalyst, Python workers, and RocksDB before timing.
        prewarm_now = datetime.now(timezone.utc)
        prewarm_batch: list[tuple[str, str]] = []
        prewarm_uuids: list[str] = []
        for idx in range(20):
            stn_id = f"STN_{idx + 1:03d}"
            ev_uuid = str(uuid.uuid4())
            prewarm_uuids.append(ev_uuid)
            prewarm_payload = build_telemetry_payload(
                station_id=stn_id,
                cell_id=f"CELL_{idx % DEFAULT_CELL_COUNT:03d}",
                raw_event_time=prewarm_now,
                ec_w=0.9,
                vwc=0.31,
                rain_flag=False,
                event_uuid=ev_uuid,
                sequence=idx + 1,
                run_id=f"{run_id}_prewarm",
                source="SIMULATOR_V4",
            )
            prewarm_batch.append((stn_id, json.dumps(prewarm_payload, separators=(",", ":"))))
        producer.send_batch(prewarm_batch, topic=topic)
        _wait_for_uuids_in_pg(prewarm_uuids, timeout_sec=settle_timeout_sec)
        wait_for_streaming_queries_ready(
            queries=("q1_fast", "q2_bronze", "q3_silver"),
            require_commits=True,
            timeout_sec=settle_timeout_sec,
        )
        warmup_count += len(prewarm_batch)

        for sec_idx in range(total_ticks):
            tick_start = time.monotonic()
            now_utc = datetime.now(timezone.utc)
            now_epoch = now_utc.timestamp()
            batch: list[tuple[str, str]] = []
            is_warmup = sec_idx < warmup_ticks

            for m_idx in range(msgs_per_sec):
                global_seq = sec_idx * msgs_per_sec + m_idx + 1
                stn_num = ((global_seq - 1) % DEFAULT_STATION_COUNT) + 1
                cell_num = (global_seq - 1) % DEFAULT_CELL_COUNT
                station_id = f"STN_{stn_num:03d}"
                ev_uuid = str(uuid.uuid4())
                payload = build_telemetry_payload(
                    station_id=station_id,
                    cell_id=f"CELL_{cell_num:03d}",
                    raw_event_time=now_utc,
                    ec_w=0.9,
                    vwc=0.31,
                    rain_flag=False,
                    event_uuid=ev_uuid,
                    sequence=global_seq,
                    run_id=run_id,
                    source="SIMULATOR_V4",
                )
                batch.append((station_id, json.dumps(payload, separators=(",", ":"))))
                if is_warmup:
                    warmup_count += 1
                else:
                    measured_sent_epoch[ev_uuid] = now_epoch

            producer.send_batch(batch, topic=topic)
            elapsed = time.monotonic() - tick_start
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)

    # Sample up to 2,000 measured UUIDs if run is huge to keep SQL IN clause compact.
    measured_uuids = list(measured_sent_epoch.keys())
    sample_uuids = measured_uuids[:2000]
    rows = _wait_for_uuids_in_pg(sample_uuids, timeout_sec=settle_timeout_sec)

    latencies_ms: list[float] = []
    for row in rows:
        uid = str(row["event_uuid"])
        sent_epoch = measured_sent_epoch.get(uid)
        created_raw = row.get("created_at")
        if sent_epoch is None or not created_raw:
            continue
        created_dt = datetime.fromisoformat(str(created_raw).replace("Z", "+00:00")).astimezone(
            timezone.utc
        )
        delta_ms = max(0.0, (created_dt.timestamp() - sent_epoch) * 1000.0)
        latencies_ms.append(delta_ms)

    stats = compute_percentiles(latencies_ms)
    print(f"[PoC P4 Part A] latency_ms={stats}")
    passed = stats["p95"] < p95_max_ms
    if not passed:
        raise AssertionError(
            f"PoC P4 Part A failed: latency p95={stats['p95']}ms >= {p95_max_ms}ms ({stats})"
        )

    return {
        "passed": passed,
        "run_id": run_id,
        "rate_msg_per_sec": rate,
        "duration_sec": duration_sec,
        "warmup_messages_skipped": warmup_count,
        "measured_messages_total": len(measured_uuids),
        "sampled_for_latency": len(latencies_ms),
        "p95_threshold_ms": p95_max_ms,
        "latency_ms": stats,
    }


def run_p4_part_b_late_events_10_90s(
    *,
    station_id: str = "STN_491",
    cell_id: str = "CELL_041",
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Part B: Inject late events (30s & 70s) during k_off counting and assert no false reset."""
    run_id = f"poc_p4_b_{int(time.time())}"
    anchor = _wait_station_clock_clear(station_id, min_headroom_sec=10.0)

    # Ensure strictly monotonic timestamps <= anchor so all non-late events stay in [-24h, +5s].
    base = anchor - timedelta(seconds=10)
    phase1_events: list[dict[str, Any]] = []
    # 3 dry events -> OFF -> ON (k_on=3)
    for i in range(3):
        phase1_events.append(
            build_telemetry_payload(
                station_id=station_id,
                cell_id=cell_id,
                raw_event_time=base + timedelta(seconds=i),
                ec_w=1.0,
                vwc=0.24,
                sequence=i + 1,
                run_id=run_id,
                source="SIMULATOR_V4",
            )
        )
    # 4 wet events -> k_off builds up to 4 (still ON, needs 6)
    for i in range(3, 7):
        phase1_events.append(
            build_telemetry_payload(
                station_id=station_id,
                cell_id=cell_id,
                raw_event_time=base + timedelta(seconds=i),
                ec_w=1.0,
                vwc=0.40,
                sequence=i + 1,
                run_id=run_id,
                source="SIMULATOR_V4",
            )
        )

    produce_kafka_messages(
        [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in phase1_events],
        topic=topic,
    )
    phase1_rows = _wait_for_uuids_in_pg(
        [ev["event_uuid"] for ev in phase1_events],
        timeout_sec=settle_timeout_sec,
    )

    # Inject 2 late events (30s and 70s older than last phase1 event) with dry VWC=0.20.
    # If late-event protection were broken, these would reset k_off=0.
    t_latest_phase1 = base + timedelta(seconds=6)
    late_events = [
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=t_latest_phase1 - timedelta(seconds=30),
            ec_w=1.0,
            vwc=0.20,
            sequence=8,
            run_id=run_id,
            source="SIMULATOR_V4",
        ),
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=t_latest_phase1 - timedelta(seconds=70),
            ec_w=1.0,
            vwc=0.20,
            sequence=9,
            run_id=run_id,
            source="SIMULATOR_V4",
        ),
    ]
    produce_kafka_messages(
        [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in late_events],
        topic=topic,
    )
    late_rows = _wait_for_uuids_in_pg(
        [ev["event_uuid"] for ev in late_events],
        timeout_sec=settle_timeout_sec,
    )

    # Send 2 more wet events (wet #5 and #6) -> #6 must transition ON -> OFF (DEBOUNCE_OFF).
    phase3_events = [
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=base + timedelta(seconds=7),
            ec_w=1.0,
            vwc=0.40,
            sequence=10,
            run_id=run_id,
            source="SIMULATOR_V4",
        ),
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=base + timedelta(seconds=8),
            ec_w=1.0,
            vwc=0.40,
            sequence=11,
            run_id=run_id,
            source="SIMULATOR_V4",
        ),
    ]
    produce_kafka_messages(
        [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in phase3_events],
        topic=topic,
    )
    phase3_rows = _wait_for_uuids_in_pg(
        [ev["event_uuid"] for ev in phase3_events],
        timeout_sec=settle_timeout_sec,
    )

    late_reasons = [r.get("reason_code") for r in late_rows]
    final_row = phase3_rows[-1]
    assertions = {
        "phase1_last_still_on": phase1_rows[-1]["valve_status"] == "ON",
        "late_events_marked_ignored": all(rc == "IGNORED_LATE_EVENT" for rc in late_reasons),
        "late_events_preserved_on": all(r["valve_status"] == "ON" for r in late_rows),
        "sixth_wet_flipped_off": (
            final_row["valve_status"] == "OFF" and final_row["reason_code"] == "DEBOUNCE_OFF"
        ),
    }
    passed = all(assertions.values())
    if not passed:
        raise AssertionError(
            f"PoC P4 Part B late-event assertion failed: {assertions}, "
            f"late_rows={late_rows}, final_row={final_row}"
        )

    return {
        "passed": passed,
        "run_id": run_id,
        "station_id": station_id,
        "assertions": assertions,
        "late_reason_codes": late_reasons,
        "final_decision": {
            "valve_status": final_row["valve_status"],
            "reason_code": final_row["reason_code"],
        },
    }


def run_p4_part_c_ring_buffer_72h_and_96h_gap(
    *,
    station_id: str = "STN_492",
    cell_id: str = "CELL_041",
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Part C: Verify 72h ring buffer expiration, >96h silence reset, and live dt<=60s cap."""
    # 1. Deterministic state-machine check for 72h expiry and >96h silence gap reset
    # (ContractValidator rejects Kafka events < -24h, so >72h jumps are verified
    # against the exact Q1 `process_station_batch` engine).
    t0 = datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    state = StationState(station_id="STN_RING_72H")

    # Step 1: High salinity at T0..T0+60s (weight=60s * 4.0)
    batch_1 = [
        {
            "event_uuid": str(uuid.uuid4()),
            "station_id": "STN_RING_72H",
            "cell_id": cell_id,
            "raw_event_time": t0.isoformat(),
            "EC_w": 4.0,
            "VWC": 0.25,
            "rain_flag": False,
            "kafka_partition": 0,
            "kafka_offset": 1,
        },
        {
            "event_uuid": str(uuid.uuid4()),
            "station_id": "STN_RING_72H",
            "cell_id": cell_id,
            "raw_event_time": (t0 + timedelta(seconds=60)).isoformat(),
            "EC_w": 4.0,
            "VWC": 0.25,
            "rain_flag": False,
            "kafka_partition": 0,
            "kafka_offset": 2,
        },
    ]
    out_1 = process_station_batch(state, batch_1)
    ec_after_initial = out_1[-1].ec_e_72h

    # Step 2: Advance to T0 + 73h (72h slot for T0 must be expired and cleared)
    batch_73h = [
        {
            "event_uuid": str(uuid.uuid4()),
            "station_id": "STN_RING_72H",
            "cell_id": cell_id,
            "raw_event_time": (t0 + timedelta(hours=73)).isoformat(),
            "EC_w": 1.0,
            "VWC": 0.25,
            "rain_flag": False,
            "kafka_partition": 0,
            "kafka_offset": 3,
        }
    ]
    out_73h = process_station_batch(state, batch_73h)
    ec_after_73h = out_73h[-1].ec_e_72h

    # Step 3: Silence gap > 96h from last event (T0 + 73h -> T0 + 73h + 96h + 1s)
    t_gap_96h = t0 + timedelta(hours=73 + 96, seconds=1)
    batch_96h = [
        {
            "event_uuid": str(uuid.uuid4()),
            "station_id": "STN_RING_72H",
            "cell_id": cell_id,
            "raw_event_time": t_gap_96h.isoformat(),
            "EC_w": 1.2,
            "VWC": 0.24,
            "rain_flag": False,
            "kafka_partition": 0,
            "kafka_offset": 4,
        }
    ]
    out_96h = process_station_batch(state, batch_96h)
    ec_after_96h = out_96h[-1].ec_e_72h

    # 2. Live Q1 pipeline dt<=60s cap verification within the legal [-24h, +5s] contract window
    anchor = _wait_station_clock_clear(station_id, min_headroom_sec=5.0)
    # Only run live dt cap cleanly if anchor - 2h is after any prior event
    live_events = [
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=anchor - timedelta(hours=2),
            ec_w=2.0,
            vwc=0.30,
            sequence=1,
            source="SIMULATOR_V4",
        ),
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=anchor - timedelta(seconds=30),
            ec_w=1.0,
            vwc=0.30,
            sequence=2,
            source="SIMULATOR_V4",
        ),
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=anchor,
            ec_w=1.0,
            vwc=0.30,
            sequence=3,
            source="SIMULATOR_V4",
        ),
    ]
    produce_kafka_messages(
        [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in live_events],
        topic=topic,
    )
    live_rows = _wait_for_uuids_in_pg(
        [ev["event_uuid"] for ev in live_events],
        timeout_sec=settle_timeout_sec,
    )
    live_ec_final = float(live_rows[-1]["ec_e_72h"])

    assertions = {
        "initial_salinity_recorded": abs(ec_after_initial - 4.0) < 1e-6,
        "expired_after_73h": abs(ec_after_73h - 1.0) < 1e-6,
        "reset_after_96h_silence": abs(ec_after_96h - 1.2) < 1e-6,
        "ring_dt_cleared_to_zero_on_96h_gap": abs(sum(state.ring_dt_sec) - 60.0) < 1e-6,
        "live_q1_dt_cap_finite": 0.0 < live_ec_final <= 2.5,
    }
    passed = all(assertions.values())
    if not passed:
        raise AssertionError(
            f"PoC P4 Part C ring-buffer/96h assertion failed: {assertions}, "
            f"ec_73h={ec_after_73h}, ec_96h={ec_after_96h}, live_ec_final={live_ec_final}"
        )

    return {
        "passed": passed,
        "assertions": assertions,
        "ec_after_initial": round(ec_after_initial, 4),
        "ec_after_73h": round(ec_after_73h, 4),
        "ec_after_96h": round(ec_after_96h, 4),
        "live_q1_ec_e_72h": round(live_ec_final, 4),
    }


def run_p4_part_d_dlq_single_writer(
    *,
    dlq_topic: str = DLQ_TOPIC,
    telemetry_topic: str = DEFAULT_TELEMETRY_TOPIC,
    dlq_timeout_sec: float = DEFAULT_DLQ_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Part D: Inject contract faults and assert Q1 skips them while Q2 writes once to DLQ."""
    run_id = f"poc_p4_d_{int(time.time())}"
    baseline_dlq_count = get_topic_message_count(topic=dlq_topic)

    now_utc = datetime.now(timezone.utc)
    uuid_err_clock = str(uuid.uuid4())
    uuid_stale_25h = str(uuid.uuid4())
    uuid_bad_ec = str(uuid.uuid4())
    malformed_marker = f"MALFORMED_{run_id}"

    fault_payloads: list[tuple[str, str]] = [
        ("STN_493", f'{{"schema_version":"telemetry.v4","broken":"{malformed_marker}"'),
        (
            "STN_493",
            json.dumps(
                build_telemetry_payload(
                    station_id="STN_493",
                    cell_id="CELL_041",
                    raw_event_time=now_utc + timedelta(seconds=30),
                    ec_w=1.0,
                    vwc=0.30,
                    event_uuid=uuid_err_clock,
                    run_id=run_id,
                    source="SIMULATOR_V4",
                ),
                separators=(",", ":"),
            ),
        ),
        (
            "STN_493",
            json.dumps(
                build_telemetry_payload(
                    station_id="STN_493",
                    cell_id="CELL_041",
                    raw_event_time=now_utc - timedelta(hours=30),
                    ec_w=1.0,
                    vwc=0.30,
                    event_uuid=uuid_stale_25h,
                    run_id=run_id,
                    source="SIMULATOR_V4",
                ),
                separators=(",", ":"),
            ),
        ),
        (
            "STN_493",
            json.dumps(
                build_telemetry_payload(
                    station_id="STN_493",
                    cell_id="CELL_041",
                    raw_event_time=now_utc,
                    ec_w=-0.5,
                    vwc=0.30,
                    event_uuid=uuid_bad_ec,
                    run_id=run_id,
                    source="SIMULATOR_V4",
                ),
                separators=(",", ":"),
            ),
        ),
    ]

    produce_kafka_messages(fault_payloads, topic=telemetry_topic)

    expected_markers = {
        "malformed": malformed_marker,
        "err_clock": uuid_err_clock,
        "stale_30h": uuid_stale_25h,
        "bad_ec": uuid_bad_ec,
    }
    marker_hits: dict[str, int] = {k: 0 for k in expected_markers}

    deadline = time.monotonic() + dlq_timeout_sec
    final_dlq_count = baseline_dlq_count
    while time.monotonic() < deadline:
        final_dlq_count = get_topic_message_count(topic=dlq_topic)
        if final_dlq_count >= baseline_dlq_count + len(fault_payloads):
            messages = read_topic_messages(
                topic=dlq_topic,
                max_messages=max(200, final_dlq_count + 10),
                timeout_ms=5000,
            )
            marker_hits = {
                name: sum(1 for msg in messages if token in msg)
                for name, token in expected_markers.items()
            }
            if all(cnt >= 1 for cnt in marker_hits.values()):
                break
        time.sleep(3.0)

    # Confirm Q1 skipped all invalid structured fault UUIDs (0 PG rows).
    pg_fault_rows = pg_query_rows(
        f"""
        SELECT event_uuid::text AS event_uuid
        FROM realtime_decisions
        WHERE event_uuid IN ({_sql_uuid_list([uuid_err_clock, uuid_stale_25h, uuid_bad_ec])})
        """
    )

    assertions = {
        "q1_skipped_all_faults_in_pg": len(pg_fault_rows) == 0,
        "dlq_count_increased": final_dlq_count >= baseline_dlq_count + len(fault_payloads),
        "each_fault_written_exactly_once": all(cnt == 1 for cnt in marker_hits.values()),
    }
    passed = all(assertions.values())
    if not passed:
        raise AssertionError(
            f"PoC P4 Part D DLQ assertion failed: {assertions}, "
            f"marker_hits={marker_hits}, pg_fault_rows={pg_fault_rows}"
        )

    return {
        "passed": passed,
        "run_id": run_id,
        "dlq_topic": dlq_topic,
        "baseline_dlq_count": baseline_dlq_count,
        "final_dlq_count": final_dlq_count,
        "marker_hits": marker_hits,
        "pg_fault_rows_count": len(pg_fault_rows),
        "assertions": assertions,
    }


def run_p4_part_e_failsafe_60s(
    *,
    station_id: str = "STN_494",
    cell_id: str = "CELL_041",
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
) -> dict[str, Any]:
    """Part E: Verify `valve_command` view flips from ON (<=60s) to OFF (>60s)."""
    run_id = f"poc_p4_e_{int(time.time())}"
    anchor = _wait_station_clock_clear(station_id, min_headroom_sec=6.0)
    base = anchor - timedelta(seconds=3)

    events = [
        build_telemetry_payload(
            station_id=station_id,
            cell_id=cell_id,
            raw_event_time=base + timedelta(seconds=i),
            ec_w=1.0,
            vwc=0.24,
            sequence=i + 1,
            run_id=run_id,
            source="SIMULATOR_V4",
        )
        for i in range(3)
    ]
    produce_kafka_messages(
        [(station_id, json.dumps(ev, separators=(",", ":"))) for ev in events],
        topic=topic,
    )
    _wait_for_uuids_in_pg([ev["event_uuid"] for ev in events], timeout_sec=settle_timeout_sec)

    # 1. Verify fresh state (<= 60s) shows valve_command == 'ON' and is_failsafe_expired == False.
    fresh_rows = pg_query_rows(
        f"""
        SELECT
            station_id,
            last_event_time,
            raw_valve_status,
            valve_command,
            is_failsafe_expired,
            EXTRACT(EPOCH FROM (now() - last_event_time)) AS age_seconds
        FROM valve_command
        WHERE station_id = '{station_id}'
        """
    )
    if not fresh_rows:
        raise AssertionError(f"Missing {station_id} in valve_command view")
    fresh = fresh_rows[0]

    # 2. Wait until PostgreSQL `now() - last_event_time > 60 seconds`.
    age_now = float(fresh["age_seconds"])
    wait_sec = max(0.0, 63.0 - age_now)
    if wait_sec > 0:
        time.sleep(wait_sec)

    expired_rows = pg_query_rows(
        f"""
        SELECT
            station_id,
            last_event_time,
            raw_valve_status,
            valve_command,
            is_failsafe_expired,
            EXTRACT(EPOCH FROM (now() - last_event_time)) AS age_seconds
        FROM valve_command
        WHERE station_id = '{station_id}'
        """
    )
    expired = expired_rows[0]

    assertions = {
        "fresh_raw_on": fresh["raw_valve_status"] == "ON",
        "fresh_command_on": fresh["valve_command"] == "ON",
        "fresh_not_expired": bool(fresh["is_failsafe_expired"]) is False,
        "stale_raw_still_on": expired["raw_valve_status"] == "ON",
        "stale_command_failsafe_off": expired["valve_command"] == "OFF",
        "stale_marked_expired": bool(expired["is_failsafe_expired"]) is True,
    }
    passed = all(assertions.values())
    if not passed:
        raise AssertionError(
            f"PoC P4 Part E fail-safe assertion failed: {assertions}, "
            f"fresh={fresh}, expired={expired}"
        )

    return {
        "passed": passed,
        "run_id": run_id,
        "station_id": station_id,
        "fresh_sample": fresh,
        "expired_sample": expired,
        "assertions": assertions,
    }


def run_p4_suite() -> dict[str, Any]:
    """Run all five PoC P4 verification parts and export structured JSON evidence."""
    part_a = run_p4_part_a_steady_state_latency()
    part_b = run_p4_part_b_late_events_10_90s()
    part_c = run_p4_part_c_ring_buffer_72h_and_96h_gap()
    part_d = run_p4_part_d_dlq_single_writer()
    part_e = run_p4_part_e_failsafe_60s()

    oom_after = assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    parts = {
        "part_a_steady_state_latency": part_a,
        "part_b_late_events_10_90s": part_b,
        "part_c_ring_buffer_72h_96h": part_c,
        "part_d_dlq_single_writer": part_d,
        "part_e_failsafe_60s": part_e,
    }
    passed = all(part["passed"] for part in parts.values()) and all(
        not c["oom_killed"] for c in oom_after
    )

    report = {
        "passed": passed,
        "completed_at_utc": utc_now_iso(),
        "latency_percentiles_ms": part_a["latency_ms"],
        "parts": parts,
        "containers_after": oom_after,
    }
    evidence_path = write_evidence_report("p4_latency_late_72h", report)
    report["evidence_path"] = str(evidence_path)
    return report


def test_p4_part_a_steady_state_latency() -> None:
    """Pytest entrypoint: Part A steady-state end-to-end latency p95 < 5000 ms."""
    res = run_p4_part_a_steady_state_latency()
    assert res["passed"] is True
    assert res["latency_ms"]["p95"] < res["p95_threshold_ms"]


def test_p4_part_b_late_events_10_90s() -> None:
    """Pytest entrypoint: Part B late events (10-90s) do not reset k_off or corrupt state."""
    res = run_p4_part_b_late_events_10_90s()
    assert res["passed"] is True


def test_p4_part_c_ring_buffer_72h_and_96h_gap() -> None:
    """Pytest entrypoint: Part C 72h sliding expiration and >96h silence gap reset."""
    res = run_p4_part_c_ring_buffer_72h_and_96h_gap()
    assert res["passed"] is True


def test_p4_part_d_dlq_single_writer() -> None:
    """Pytest entrypoint: Part D Q2 sole DLQ writer and Q1 skips invalid payloads."""
    res = run_p4_part_d_dlq_single_writer()
    assert res["passed"] is True


def test_p4_part_e_failsafe_60s() -> None:
    """Pytest entrypoint: Part E PostgreSQL valve_command failsafe >60s -> OFF."""
    res = run_p4_part_e_failsafe_60s()
    assert res["passed"] is True


def main() -> int:
    print("[PoC P4] Running P4 verification suite (Parts A-E)...")
    report = run_p4_suite()
    print(json.dumps(report["latency_percentiles_ms"], indent=2))
    print(
        f"POC P4 PASSED: p95={report['latency_percentiles_ms']['p95']}ms, "
        f"evidence={report['evidence_path']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
