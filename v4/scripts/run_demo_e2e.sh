#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
V4_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${V4_DIR}/docker-compose.yml"
GRAFANA_URL="${V4_GRAFANA_URL:-http://localhost:3000}"
GRAFANA_DASHBOARD_URL="${GRAFANA_URL%/}/d/v4-irrigation-salinity"
SPARK_UI_URL="${V4_SPARK_UI_URL:-http://127.0.0.1:4040}"
PG_USER="${POSTGRES_USER:-agri_user}"
PG_DB="${POSTGRES_DB:-v4_agri}"
PG_PASS="${POSTGRES_PASSWORD:-agri_pass}"
KAFKA_TOPIC="${KAFKA_TELEMETRY_TOPIC:-sensor_data}"
V4_DEMO_MODE="${V4_DEMO_MODE:-false}"

MODE=""

usage() {
  cat <<EOF
Usage: $(basename "$0") (--dry-run | --execute)

V4.0 Lean Edition — 8-10 Minute Live Defense Demo Orchestrator.
Demonstrates end-to-end streaming, salinity lockout, UTC+7 forecast rollover,
emergency low-VWC override, fail-safe >60s valve shutoff, and Delta time-travel.

Options:
  --dry-run   Validate arguments and print all 5 demo steps without running Docker commands.
  --execute   Execute the live 5-step demo against the running V4 Docker Compose stack.
  -h, --help  Show this help message and exit.
EOF
}

parse_args() {
  if [[ $# -eq 0 ]]; then
    usage
    exit 1
  fi
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dry-run)
        MODE="dry-run"
        shift
        ;;
      --execute)
        MODE="execute"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        echo "ERROR: Unknown argument: $1" >&2
        usage >&2
        exit 1
        ;;
    esac
  done
}

run_or_print() {
  local label="$1"
  shift
  if [[ "${MODE}" == "dry-run" ]]; then
    echo "  [DRY-RUN] ${label}: $*"
    return 0
  fi
  echo "  [RUN] ${label}"
  "$@"
}

pg_query() {
  local sql="$1"
  if [[ "${MODE}" == "dry-run" ]]; then
    echo "  [DRY-RUN] PG SQL: ${sql}"
    return 0
  fi
  docker exec -i v4-postgres env "PGPASSWORD=${PG_PASS}" \
    psql -U "${PG_USER}" -d "${PG_DB}" -c "${sql}"
}

step_1_cluster_and_grafana_health() {
  echo ""
  echo "=== [Step 1/5] Cluster Health & Grafana 11 Auto-Provisioned Dashboard ==="
  echo "  V4_DEMO_MODE=${V4_DEMO_MODE} (PoC thresholds unchanged when false/unset)"
  echo "  Grafana Dashboard URL: ${GRAFANA_DASHBOARD_URL}"
  run_or_print "Compose services status" docker compose -f "${COMPOSE_FILE}" ps
  if [[ "${MODE}" == "dry-run" ]]; then
    echo "  [DRY-RUN] Check Spark Driver UI: curl -fsS ${SPARK_UI_URL}/api/v1/applications"
    echo "  [DRY-RUN] Check Grafana Health: curl -fsS ${GRAFANA_URL}/api/health"
    echo "  [DRY-RUN] Check Grafana Dashboard UID: curl -fsS -u admin:admin ${GRAFANA_URL}/api/dashboards/uid/v4-irrigation-salinity"
  else
    curl -fsS "${SPARK_UI_URL}/api/v1/applications" >/dev/null
    curl -fsS "${GRAFANA_URL}/api/health"
    echo ""
    curl -fsS -u "${GRAFANA_ADMIN_USER:-admin}:${GRAFANA_ADMIN_PASSWORD:-admin}" \
      "${GRAFANA_URL}/api/dashboards/uid/v4-irrigation-salinity" | head -c 300
    echo ""
  fi
}

step_2_steady_telemetry() {
  echo ""
  echo "=== [Step 2/5] Normal Steady Telemetry (Valves Normal / Healthy Moisture) ==="
  run_or_print "Emit steady telemetry (25 msg/s x 15s)" \
    docker exec v4-spark-driver /opt/venv/bin/python3 -m simulator.kafka_telemetry_sim \
      --mode standard --rate 25 --duration 15 --extreme-ec-prob 0.0 \
      --bootstrap-servers kafka:9092 --topic "${KAFKA_TOPIC}"
  pg_query "SELECT decision, COUNT(*) AS stations FROM valve_command GROUP BY decision ORDER BY stations DESC;"
}

step_3_salinity_spike_lockout() {
  echo ""
  echo "=== [Step 3/5] Tidal Salinity Spike -> Immediate SALINITY_LOCKOUT (Valves OFF) ==="
  run_or_print "Emit tidal salinity spike (30 msg/s x 15s, extreme_ec_prob=0.45)" \
    docker exec v4-spark-driver /opt/venv/bin/python3 -m simulator.kafka_telemetry_sim \
      --mode tidal_salinity --rate 30 --duration 15 --extreme-ec-prob 0.45 \
      --bootstrap-servers kafka:9092 --topic "${KAFKA_TOPIC}"
  pg_query "SELECT station_id, ROUND(ec_w::numeric, 3) AS ec_w, ROUND(vwc::numeric, 4) AS vwc, decision, reason_code, created_at FROM realtime_decisions WHERE reason_code = 'SALINITY_LOCKOUT' ORDER BY created_at DESC LIMIT 10;"
}

step_4_utc7_forecast_rollover_and_override() {
  echo ""
  echo "=== [Step 4/5] UTC+7 Forecast Rollover, Atomic Drop & Emergency Low-VWC Override ==="
  local today_utc7
  today_utc7="$(TZ=Asia/Ho_Chi_Minh date +%Y-%m-%d)"
  if [[ "${MODE}" == "dry-run" ]]; then
    echo "  [DRY-RUN] Atomic forecast drop for UTC+7 date=${today_utc7} into /data/lakehouse/forecasts/date=${today_utc7}.json"
    echo "  [DRY-RUN] Optional host ML synthetic export: PYTHONPATH=. python3 -m v4.src.ml_batch.export_forecast_json --synthetic --date ${today_utc7}"
  else
    docker exec -i v4-spark-driver /opt/venv/bin/python3 - "${today_utc7}" <<'PY'
import json
import os
import sys
from datetime import datetime, timedelta, timezone

date_utc7 = sys.argv[1]
vn_tz = timezone(timedelta(hours=7))
payload = {
    "forecast_version": "v4.0-demo-utc7",
    "model_name": "synthetic_replay",
    "date_utc7": date_utc7,
    "forecast_date_utc7": date_utc7,
    "generated_at_utc7": datetime.now(vn_tz).isoformat(timespec="seconds"),
    "region": "An Giang - Dong Thap",
    "thresholds": {"mad": 0.28, "fc": 0.38},
    "cells": {
        f"CELL_{idx:03d}": {
            "theta_hat": 0.35,
            "quantile_level": 0.5,
            "moisture_class": "SUFFICIENT",
        }
        for idx in range(42)
    },
}
out_dir = "/data/lakehouse/forecasts"
os.makedirs(out_dir, exist_ok=True)
target = os.path.join(out_dir, f"date={date_utc7}.json")
tmp = os.path.join(out_dir, f"date={date_utc7}.json.tmp.{os.getpid()}")
with open(tmp, "w", encoding="utf-8", newline="\n") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
    f.flush()
    os.fsync(f.fileno())
os.replace(tmp, target)
print(f"Atomically dropped UTC+7 forecast JSON: {target}")
PY
  fi
  run_or_print "Emit UTC+7 rollover + critical low-VWC emergency batch" \
    docker exec v4-spark-driver /opt/venv/bin/python3 -m simulator.kafka_telemetry_sim \
      --mode utc7_rollover --total-messages 100 --rate 50 --rollover-date "${today_utc7}" \
      --bootstrap-servers kafka:9092 --topic "${KAFKA_TOPIC}"
  pg_query "SELECT station_id, ROUND(vwc::numeric, 4) AS vwc, ROUND(ec_w::numeric, 3) AS ec_w, decision, reason_code, created_at FROM realtime_decisions WHERE reason_code LIKE 'EMERGENCY_LOW_VWC_OVERRIDE%' ORDER BY created_at DESC LIMIT 10;"
}

step_5_failsafe_and_delta_time_travel() {
  echo ""
  echo "=== [Step 5/5] Fail-Safe (>60s Silence -> OFF) & Delta Time-Travel Restore ==="
  pg_query "SELECT valve_command, is_failsafe_expired, COUNT(*) AS stations FROM valve_command GROUP BY valve_command, is_failsafe_expired ORDER BY is_failsafe_expired DESC, valve_command;"
  if [[ "${MODE}" == "dry-run" ]]; then
    echo "  [DRY-RUN] Run Delta Time-Travel demo on /data/lakehouse/gold/gold_daily_summary via local maint_worker.restore_gold_table_to_version()"
  else
    docker exec -i v4-spark-driver sh -c 'cat > /tmp/v4_demo_timetravel.py && /opt/spark/bin/spark-submit --master "local[1]" --driver-memory 256m --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /tmp/v4_demo_timetravel.py; rc=$?; rm -f /tmp/v4_demo_timetravel.py; exit $rc' <<'PY'
import json
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from streaming import maint_worker

spark = (
    SparkSession.builder.appName("V4-Demo-TimeTravel")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
silver_path = "/data/lakehouse/silver/telemetry_clean"
gold_path = "/data/lakehouse/gold/gold_daily_summary"
if not DeltaTable.isDeltaTable(spark, gold_path):
    res = maint_worker.refresh_gold_daily_summary(spark, silver_path, gold_path)
    print("Initialized gold_daily_summary for demo:", res)

if DeltaTable.isDeltaTable(spark, gold_path):
    hist = DeltaTable.forPath(spark, gold_path).history(5).select("version").collect()
    v0 = int(hist[0]["version"])
    r0 = int(spark.read.format("delta").load(gold_path).count())
    DeltaTable.forPath(spark, gold_path).delete("1 = 1")
    r_after_bad = int(spark.read.format("delta").load(gold_path).count())
    restored = maint_worker.restore_gold_table_to_version(spark, gold_path, version=v0)
    print(json.dumps({"v0": v0, "r0": r0, "after_bad_delete": r_after_bad, "restored": restored}, indent=2))
else:
    print("Skipped Delta time-travel: Silver table not yet populated.")
spark.stop()
PY
  fi
}

main() {
  parse_args "$@"
  echo "V4 Precision Agriculture — Live Defense Demo (${MODE})"
  step_1_cluster_and_grafana_health
  step_2_steady_telemetry
  step_3_salinity_spike_lockout
  step_4_utc7_forecast_rollover_and_override
  step_5_failsafe_and_delta_time_travel
  echo ""
  echo "DEMO ORCHESTRATION COMPLETE (${MODE})."
}

main "$@"
