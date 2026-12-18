# Live Defense Demo Runbook (8–10 Minutes) — V4.0 Lean Lakehouse

This runbook maps 1-to-1 to `v4/scripts/run_demo_e2e.sh` for the 8–10 minute thesis defense demonstration. All steps target the running V4 Docker Compose stack (`v4/docker-compose.yml`).

---

## 1. Pre-Demo Checklist (T-5 Minutes)

1. **Verify host disk free space (`> 10 GB`):**
   ```bash
   df -h /mnt/c
   ```
2. **Verify Docker Compose cluster health (`7/7` core containers running, `OOMKilled=false`):**
   ```bash
   docker compose -f v4/docker-compose.yml ps
   docker inspect --format '{{.Name}}: running={{.State.Running}} oom={{.State.OOMKilled}}' \
     v4-kafka v4-spark-master v4-spark-driver v4-spark-worker-1 v4-spark-worker-2 v4-postgres v4-grafana
   ```
3. **Verify browser & monitoring endpoints before speaking:**
   - **Grafana 11 Dashboard (11 panels):** `http://localhost:3000/d/v4-irrigation-salinity` (credentials: `admin` / `admin`)
   - **Spark Driver UI:** `http://localhost:4040` (`http://127.0.0.1:4040/api/v1/applications`)
4. **Dry-run verification (optional sanity check without mutating state):**
   ```bash
   bash v4/scripts/run_demo_e2e.sh --dry-run
   ```
5. **Confirm `V4_DEMO_MODE` policy:** Keep `V4_DEMO_MODE=false` (default) so PoC safety thresholds remain identical to verified Sprint 2/3 benchmarks.
6. **Launch live orchestrator during defense:**
   ```bash
   bash v4/scripts/run_demo_e2e.sh --execute
   ```

---

## 2. Timed Live Demo Script (8–10 Minutes, 5 Segments)

### Segment 1 (`[0:00–1:30]`) — Cluster Health, Grafana 11 & Steady Telemetry
- **Script Steps:** `step_1_cluster_and_grafana_health` + `step_2_steady_telemetry`
- **Automated Actions in `run_demo_e2e.sh`:**
  1. Checks `docker compose -f v4/docker-compose.yml ps`, Spark Driver UI (`http://127.0.0.1:4040/api/v1/applications`), Grafana `/api/health`, and dashboard UID `v4-irrigation-salinity`.
  2. Emits steady telemetry (`--mode standard --rate 25 --duration 15 --extreme-ec-prob 0.0` into Kafka topic `sensor_data`).
  3. Queries PostgreSQL `valve_command`:
     ```sql
     SELECT decision, COUNT(*) AS stations FROM valve_command GROUP BY decision ORDER BY stations DESC;
     ```
- **Talking Points & Expected Visuals:**
  - Highlight the V4.0 Lean Edition running in `6.3 GiB` WSL2 RAM across 7 containers (`OOMKilled=false`).
  - Point out live micro-batch metrics (`1.5s` Q1 trigger) and steady valve state in Grafana (`http://localhost:3000/d/v4-irrigation-salinity`).

### Segment 2 (`[1:30–3:30]`) — Tidal Salinity Spike -> Immediate `SALINITY_LOCKOUT`
- **Script Step:** `step_3_salinity_spike_lockout`
- **Automated Actions in `run_demo_e2e.sh`:**
  1. Injects tidal salinity intrusion (`--mode tidal_salinity --rate 30 --duration 15 --extreme-ec-prob 0.45`).
  2. Queries recent lockout rows in `realtime_decisions`:
     ```sql
     SELECT station_id, ROUND(ec_w::numeric, 3) AS ec_w, ROUND(vwc::numeric, 4) AS vwc,
            decision, reason_code, created_at
     FROM realtime_decisions
     WHERE reason_code = 'SALINITY_LOCKOUT'
     ORDER BY created_at DESC LIMIT 10;
     ```
- **Talking Points & Expected Visuals:**
  - Explain how `Q1 Fast Path` evaluates both instantaneous salinity (`ec_w`) and the 72-hour sliding ring buffer (`ec_e_72h`).
  - Show immediate valve closure (`decision = OFF`, `reason_code = SALINITY_LOCKOUT`) on the Grafana dashboard to prevent crop salt damage in the Mekong Delta.

### Segment 3 (`[3:30–5:30]`) — UTC+7 Atomic Forecast Drop, Midnight Rollover & Emergency Low-VWC Override
- **Script Step:** `step_4_utc7_forecast_rollover_and_override`
- **Automated Actions in `run_demo_e2e.sh`:**
  1. Atomically writes `/data/lakehouse/forecasts/date=<today_utc7>.json` inside `v4-spark-driver` via temp file + `fsync` + `os.replace` (`forecast_version="v4.0-demo-utc7"`, `moisture_class="SUFFICIENT"`, `theta_hat=0.35`, `42` cells `CELL_000`–`CELL_041`).
  2. Emits UTC+7 rollover and critical low-VWC events (`--mode utc7_rollover --total-messages 100 --rate 50 --rollover-date <today_utc7>`).
  3. Queries `realtime_decisions` for emergency overrides:
     ```sql
     SELECT station_id, ROUND(vwc::numeric, 4) AS vwc, ROUND(ec_w::numeric, 3) AS ec_w,
            decision, reason_code, created_at
     FROM realtime_decisions
     WHERE reason_code LIKE 'EMERGENCY_LOW_VWC_OVERRIDE%'
     ORDER BY created_at DESC LIMIT 10;
     ```
- **Talking Points & Expected Visuals:**
  - Emphasize zero-restart hot-reloading of daily UTC+7 ML forecasts (`os.replace`) and correct `Asia/Ho_Chi_Minh` (`UTC+7`) date alignment across midnight.
  - Highlight the defense-in-depth safety hierarchy: even when the ML forecast predicts `SUFFICIENT` moisture (or under El Nino delayed monsoon conditions), local `vwc < 0.18` triggers `EMERGENCY_LOW_VWC_OVERRIDE` (`decision = ON`), while `SALINITY_LOCKOUT` always stays top-priority `OFF`.

### Segment 4 (`[5:30–7:30]`) — Fail-Safe `> 60s` Silence Shutoff (`OFF`)
- **Script Step:** `step_5_failsafe_and_delta_time_travel` (Part 1: PostgreSQL Fail-Safe View)
- **Automated Actions in `run_demo_e2e.sh`:**
  1. Queries the live `valve_command` view in PostgreSQL:
     ```sql
     SELECT valve_command, is_failsafe_expired, COUNT(*) AS stations
     FROM valve_command
     GROUP BY valve_command, is_failsafe_expired
     ORDER BY is_failsafe_expired DESC, valve_command;
     ```
- **Talking Points & Expected Visuals:**
  - Explain how `valve_command` enforces a strict `> 60s` freshness lease at read time (`is_failsafe_expired = true` -> `valve_command = OFF`), ensuring no valve stays stuck `ON` if a sensor node loses connectivity or power.

### Segment 5 (`[7:30–9:30]`) — Gold Delta Time-Travel Restore
- **Script Step:** `step_5_failsafe_and_delta_time_travel` (Part 2: Delta Lake Time-Travel)
- **Automated Actions in `run_demo_e2e.sh`:**
  1. Ensures `/data/lakehouse/gold/gold_daily_summary` exists (building from `/data/lakehouse/silver/telemetry_clean` if needed via `maint_worker.refresh_gold_daily_summary`).
  2. Records current Gold version `v0` and row count `r0`, executes a destructive delete (`DeltaTable.forPath(spark, gold_path).delete("1 = 1")`, leaving `0` rows), and invokes `maint_worker.restore_gold_table_to_version(spark, gold_path, version=v0)`.
  3. Prints JSON summary (`v0`, `r0`, `after_bad_delete`, `restored`).
- **Talking Points & Expected Visuals:**
  - Connect the live step to PoC P6 benchmark results: full `RESTORE TABLE ... TO VERSION AS OF` on `gold_daily_summary` (`446` rows, `v0=26` -> `v1=27` -> `v0=26`) completed in **`9.3612s`** (`< 10.0s`) in-session while `Q1`, `Q2`, and `Q3` streaming queries ran uninterrupted.

---

## 3. Post-Demo Cleanup

After concluding Q&A, reset PoC/demo volumes cleanly and reclaim disk space:

```bash
# Preview actions first (optional)
bash v4/scripts/reset_poc_volumes.sh --dry-run

# Execute full PoC/demo volume cleanup
bash v4/scripts/reset_poc_volumes.sh --execute
```
