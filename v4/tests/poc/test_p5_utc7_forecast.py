#!/usr/bin/env python3
"""PoC P5 Verification Suite: UTC+7 Forecast Rollover, Live Atomic Drop, Override & Grafana.

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    python3 v4/tests/poc/test_p5_utc7_forecast.py
    pytest -q v4/tests/poc/test_p5_utc7_forecast.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from v4.tests.poc._poc_helpers import (
    DEFAULT_SPARK_DRIVER_CONTAINER,
    DEFAULT_TELEMETRY_TOPIC,
    EVIDENCE_DIR_S3,
    EXPECTED_CONTAINERS,
    VN_TZ,
    PersistentKafkaProducer,
    assert_no_oom_killed,
    atomic_write_forecast_in_driver,
    build_deterministic_forecast_payload,
    build_telemetry_payload,
    check_spark_driver_active,
    grafana_api_get,
    pg_query_rows,
    remove_forecast_in_driver,
    utc_now_iso,
    wait_for_streaming_queries_ready,
    write_evidence_report,
)

DEFAULT_SETTLE_TIMEOUT_SEC = float(os.getenv("POC_P5_SETTLE_TIMEOUT_SEC", "120.0"))
DEFAULT_GRAFANA_DASHBOARD_UID = "v4-irrigation-salinity"
DEFAULT_GRAFANA_DATASOURCE_UID = "v4-postgres"


def _sql_uuid_list(uuids: list[str]) -> str:
    return ", ".join(f"'{u}'::uuid" for u in uuids)


def _wait_for_uuids_in_pg(
    uuids: list[str],
    timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> dict[str, dict[str, Any]]:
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
        by_uuid = {str(r["event_uuid"]): r for r in rows}
        if len(by_uuid) >= len(uuids):
            return by_uuid
        time.sleep(1.5)
    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for {len(uuids)} UUIDs in PostgreSQL; "
        f"observed {len({str(r['event_uuid']) for r in rows})}"
    )


def _select_clean_station_ids(count: int, target_min_epoch: float) -> list[str]:
    """Select `STN_9xx` IDs whose `last_event_time` in PG is absent or < `target_min_epoch`."""
    rows = pg_query_rows(
        "SELECT station_id, last_event_time FROM station_current_status "
        "WHERE station_id LIKE 'STN_9%'"
    )
    existing_epochs: dict[str, float] = {}
    for row in rows:
        stn = str(row["station_id"])
        raw_ts = row.get("last_event_time")
        if raw_ts:
            dt = datetime.fromisoformat(str(raw_ts)).astimezone(UTC)
            existing_epochs[stn] = dt.timestamp()

    chosen: list[str] = []
    for num in range(999, 899, -1):
        candidate = f"STN_{num:03d}"
        last_epoch = existing_epochs.get(candidate)
        if last_epoch is None or last_epoch < target_min_epoch:
            chosen.append(candidate)
            if len(chosen) >= count:
                return chosen
    raise AssertionError(
        f"Unable to find {count} clean STN_9xx station IDs before epoch {target_min_epoch}"
    )


def _drop_atomic_forecast(
    date_utc7: str,
    *,
    cell_overrides: dict[str, float] | None = None,
    try_export_script: bool = False,
) -> dict[str, Any]:
    """Drop atomic UTC+7 forecast JSON into `v4-spark-driver` using exporter or stdlib builder."""
    if try_export_script and not cell_overrides:
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "v4.src.ml_batch.export_forecast_json",
                "--synthetic",
                "--date",
                date_utc7,
                "--output-dir",
                "/tmp/v4_p5_forecasts",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            generated_path = f"/tmp/v4_p5_forecasts/date={date_utc7}.json"
            with open(generated_path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
            target = atomic_write_forecast_in_driver(date_utc7, payload)
            return {"mode": "export_forecast_json", "target_path": target, "payload": payload}

    payload = build_deterministic_forecast_payload(date_utc7, cell_overrides=cell_overrides)
    target = atomic_write_forecast_in_driver(date_utc7, payload)
    return {"mode": "deterministic_atomic_drop", "target_path": target, "payload": payload}


def run_p5_part_a_missing_forecast_and_live_drop(
    *,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Part A: Missing UTC+7 forecast -> UNKNOWN (no negative cache), then live atomic drop."""
    assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    app_before = check_spark_driver_active()
    app_id_before = str(app_before["app"].get("id", ""))
    wait_for_streaming_queries_ready(
        queries=("q1_fast", "q2_bronze", "q3_silver"),
        require_commits=True,
        timeout_sec=settle_timeout_sec,
    )

    now_utc = datetime.now(UTC)
    now_vn = now_utc.astimezone(VN_TZ)
    today_utc7 = now_vn.strftime("%Y-%m-%d")

    station_id = _select_clean_station_ids(1, (now_utc - timedelta(seconds=30)).timestamp())[0]
    cell_id = "CELL_005"

    # 1. Remove today's UTC+7 forecast JSON and verify UNKNOWN fallback without crashing.
    remove_forecast_in_driver(today_utc7, driver_container=DEFAULT_SPARK_DRIVER_CONTAINER)

    uuid_missing = str(uuid.uuid4())
    ev_missing = build_telemetry_payload(
        station_id=station_id,
        cell_id=cell_id,
        raw_event_time=now_utc - timedelta(seconds=5),
        ec_w=0.8,
        vwc=0.31,
        rain_flag=False,
        event_uuid=uuid_missing,
        sequence=1,
        run_id=f"poc_p5_a_{int(time.time())}",
        source="SIMULATOR_V4",
    )
    with PersistentKafkaProducer(topic=topic) as producer:
        producer.send_batch([(station_id, json.dumps(ev_missing, separators=(",", ":")))])

    rows_missing = _wait_for_uuids_in_pg([uuid_missing], timeout_sec=settle_timeout_sec)
    missing_reason = str(rows_missing[uuid_missing].get("reason_code") or "")
    if "UNKNOWN" not in missing_reason:
        raise AssertionError(
            f"Expected UNKNOWN forecast fallback reason_code when date={today_utc7}.json is "
            f"absent, got {rows_missing[uuid_missing]}"
        )

    # 2. Atomically drop date=YYYY-MM-DD.json WITHOUT restarting Q1.
    drop_info = _drop_atomic_forecast(today_utc7, try_export_script=True)

    uuid_loaded = str(uuid.uuid4())
    ev_loaded = build_telemetry_payload(
        station_id=station_id,
        cell_id=cell_id,
        raw_event_time=datetime.now(UTC),
        ec_w=0.8,
        vwc=0.31,
        rain_flag=False,
        event_uuid=uuid_loaded,
        sequence=2,
        run_id=f"poc_p5_a_{int(time.time())}",
        source="SIMULATOR_V4",
    )
    with PersistentKafkaProducer(topic=topic) as producer:
        producer.send_batch([(station_id, json.dumps(ev_loaded, separators=(",", ":")))])

    rows_loaded = _wait_for_uuids_in_pg([uuid_loaded], timeout_sec=settle_timeout_sec)
    loaded_reason = str(rows_loaded[uuid_loaded].get("reason_code") or "")
    if "UNKNOWN" in loaded_reason or not loaded_reason:
        raise AssertionError(
            f"Q1 failed to pick up live atomic forecast drop (negative-cache regression?): "
            f"{rows_loaded[uuid_loaded]}"
        )

    app_after = check_spark_driver_active()
    app_id_after = str(app_after["app"].get("id", ""))
    if app_id_before != app_id_after:
        raise AssertionError(
            f"Spark application restarted during live forecast drop: {app_id_before} -> {app_id_after}"
        )

    return {
        "passed": True,
        "date_utc7": today_utc7,
        "station_id": station_id,
        "cell_id": cell_id,
        "missing_reason_code": missing_reason,
        "loaded_reason_code": loaded_reason,
        "drop_mode": drop_info["mode"],
        "target_path": drop_info["target_path"],
        "spark_app_id": app_id_after,
    }


def run_p5_part_b_utc7_midnight_rollover_and_override(
    *,
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    settle_timeout_sec: float = DEFAULT_SETTLE_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Part B: Cross 23:59:55+07:00 -> 00:00:05+07:00 and verify override + salinity priority."""
    now_vn = datetime.now(UTC).astimezone(VN_TZ)
    midnight_vn = datetime(now_vn.year, now_vn.month, now_vn.day, 0, 0, 0, tzinfo=VN_TZ)
    # Guard against running in the first 7 seconds after midnight where +5s could hit > +5s bound.
    if (now_vn - midnight_vn).total_seconds() < 7.0:
        time.sleep(7.0 - (now_vn - midnight_vn).total_seconds())

    t_before_midnight_utc = (midnight_vn - timedelta(seconds=5)).astimezone(UTC)
    t_after_midnight_utc = (midnight_vn + timedelta(seconds=5)).astimezone(UTC)
    day_d = (midnight_vn - timedelta(days=1)).strftime("%Y-%m-%d")
    day_d_plus_1 = midnight_vn.strftime("%Y-%m-%d")

    stn_emerg, stn_saline = _select_clean_station_ids(2, t_before_midnight_utc.timestamp())

    # Day D: DEFICIT on CELL_006; Day D+1: SUFFICIENT (0.35) on CELL_006 and CELL_007.
    _drop_atomic_forecast(day_d, cell_overrides={"CELL_006": 0.24, "CELL_007": 0.24})
    _drop_atomic_forecast(day_d_plus_1, cell_overrides={"CELL_006": 0.35, "CELL_007": 0.35})

    run_id = f"poc_p5_b_{int(time.time())}"
    uuid_day_d = str(uuid.uuid4())
    uuid_emerg = str(uuid.uuid4())
    uuid_saline = str(uuid.uuid4())

    ev_day_d = build_telemetry_payload(
        station_id=stn_emerg,
        cell_id="CELL_006",
        raw_event_time=t_before_midnight_utc,
        ec_w=0.8,
        vwc=0.31,
        rain_flag=False,
        event_uuid=uuid_day_d,
        sequence=1,
        run_id=run_id,
        source="SIMULATOR_V4",
    )
    ev_emerg = build_telemetry_payload(
        station_id=stn_emerg,
        cell_id="CELL_006",
        raw_event_time=t_after_midnight_utc,
        ec_w=0.8,
        vwc=0.16,
        rain_flag=False,
        event_uuid=uuid_emerg,
        sequence=2,
        run_id=run_id,
        source="SIMULATOR_V4",
    )
    ev_saline = build_telemetry_payload(
        station_id=stn_saline,
        cell_id="CELL_007",
        raw_event_time=t_after_midnight_utc,
        ec_w=3.5,
        vwc=0.15,
        rain_flag=False,
        event_uuid=uuid_saline,
        sequence=1,
        run_id=run_id,
        source="SIMULATOR_V4",
    )

    with PersistentKafkaProducer(topic=topic) as producer:
        producer.send_batch(
            [
                (stn_emerg, json.dumps(ev_day_d, separators=(",", ":"))),
                (stn_emerg, json.dumps(ev_emerg, separators=(",", ":"))),
                (stn_saline, json.dumps(ev_saline, separators=(",", ":"))),
            ]
        )

    rows = _wait_for_uuids_in_pg(
        [uuid_day_d, uuid_emerg, uuid_saline],
        timeout_sec=settle_timeout_sec,
    )

    day_d_row = rows[uuid_day_d]
    emerg_row = rows[uuid_emerg]
    saline_row = rows[uuid_saline]

    if day_d_row["reason_code"] != "FORECAST_ASSISTED_HOLD_OFF":
        raise AssertionError(f"Expected Day D FORECAST_ASSISTED_HOLD_OFF, got {day_d_row}")
    if emerg_row["decision"] != "ON" or (
        emerg_row["reason_code"] != "EMERGENCY_LOW_VWC_OVERRIDE_FORECAST"
    ):
        raise AssertionError(
            f"Expected Day D+1 emergency low-VWC override ON despite SUFFICIENT forecast, "
            f"got {emerg_row}"
        )
    if saline_row["decision"] != "OFF" or saline_row["reason_code"] != "SALINITY_LOCKOUT":
        raise AssertionError(
            f"Expected salinity lockout OFF to override emergency low-VWC, got {saline_row}"
        )

    return {
        "passed": True,
        "day_d_utc7": day_d,
        "day_d_plus_1_utc7": day_d_plus_1,
        "station_emergency": stn_emerg,
        "station_salinity": stn_saline,
        "day_d_reason": day_d_row["reason_code"],
        "emergency_decision": emerg_row["decision"],
        "emergency_reason": emerg_row["reason_code"],
        "salinity_decision": saline_row["decision"],
        "salinity_reason": saline_row["reason_code"],
    }


def run_p5_part_c_grafana_live_provisioning() -> dict[str, Any]:
    """Part C: Verify Grafana 11 health, PostgreSQL datasource UID, and auto-provisioned dashboard."""
    health_code, health_body = grafana_api_get("/api/health")
    if health_code != 200 or health_body.get("database") != "ok":
        raise AssertionError(f"Grafana /api/health unhealthy: {health_code} {health_body}")

    ds_code, ds_body = grafana_api_get(f"/api/datasources/uid/{DEFAULT_GRAFANA_DATASOURCE_UID}")
    if ds_code != 200 or ds_body.get("type") not in {"postgres", "grafana-postgresql-datasource"}:
        raise AssertionError(f"Grafana PostgreSQL datasource missing: {ds_code} {ds_body}")

    dash_code, dash_body = grafana_api_get(f"/api/dashboards/uid/{DEFAULT_GRAFANA_DASHBOARD_UID}")
    dashboard = dash_body.get("dashboard", {})
    panels = dashboard.get("panels", [])
    if dash_code != 200 or dashboard.get("uid") != DEFAULT_GRAFANA_DASHBOARD_UID or len(panels) < 8:
        raise AssertionError(
            f"Grafana auto-provisioned dashboard invalid: code={dash_code}, "
            f"uid={dashboard.get('uid')}, panels={len(panels)}"
        )

    oom_status = assert_no_oom_killed(EXPECTED_CONTAINERS, require_running=True)
    return {
        "passed": True,
        "health": health_body,
        "datasource_uid": ds_body.get("uid"),
        "dashboard_uid": dashboard.get("uid"),
        "panel_count": len(panels),
        "containers": oom_status,
    }


def run_all_p5() -> dict[str, Any]:
    part_a = run_p5_part_a_missing_forecast_and_live_drop()
    part_b = run_p5_part_b_utc7_midnight_rollover_and_override()
    part_c = run_p5_part_c_grafana_live_provisioning()
    report = {
        "passed": bool(part_a["passed"] and part_b["passed"] and part_c["passed"]),
        "completed_at_utc": utc_now_iso(),
        "part_a_missing_and_live_drop": part_a,
        "part_b_utc7_rollover_and_override": part_b,
        "part_c_grafana_provisioning": part_c,
    }
    evidence_path = write_evidence_report(
        "p5_utc7_forecast",
        report,
        evidence_dir=EVIDENCE_DIR_S3,
    )
    print(f"[PoC P5] Evidence written to {evidence_path}")
    return report


def test_p5_part_a_missing_forecast_unknown_and_live_atomic_drop() -> None:
    """Pytest: missing UTC+7 JSON -> UNKNOWN (no negative cache), then live atomic drop."""
    res = run_p5_part_a_missing_forecast_and_live_drop()
    assert res["passed"] is True
    assert "UNKNOWN" in res["missing_reason_code"]
    assert "UNKNOWN" not in res["loaded_reason_code"]


def test_p5_part_b_utc7_midnight_rollover_and_emergency_override() -> None:
    """Pytest: UTC+7 midnight rollover, emergency low-VWC override, and salinity lockout."""
    res = run_p5_part_b_utc7_midnight_rollover_and_override()
    assert res["passed"] is True
    assert res["emergency_decision"] == "ON"
    assert res["salinity_decision"] == "OFF"


def test_p5_part_c_grafana_live_provisioning() -> None:
    """Pytest: Grafana 11 live /api/health, v4-postgres datasource, and dashboard API."""
    res = run_p5_part_c_grafana_live_provisioning()
    assert res["passed"] is True
    assert res["panel_count"] >= 8
    write_evidence_report(
        "p5_utc7_forecast",
        {"passed": True, "part_c_grafana_provisioning": res},
        evidence_dir=EVIDENCE_DIR_S3,
    )


def main() -> int:
    report = run_all_p5()
    print(json.dumps(report, indent=2))
    print("POC P5 PASSED: UTC+7 forecast rollover, live atomic drop, override & Grafana verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
