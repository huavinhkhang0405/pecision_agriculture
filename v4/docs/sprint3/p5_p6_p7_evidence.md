# Verification Evidence Report — PoC P5, P6 & P7 (Sprint 3 Closure)

This document consolidates the verified experimental evidence for Sprint 3 Proof-of-Concept gates **PoC P5**, **PoC P6 (Part A & Part B)**, and **PoC P7**, grounded in the raw artifacts stored under `v4/data/poc_evidence/s3/`. It serves as the primary empirical reference for Chapter 4 of the thesis report and the 8–10 minute live defense demonstration.

---

## Verification Scope & Test Environment

- **Source Branch:** `feat/v4-lean-lakehouse`
- **Verified Sprint 3 Commits:**
  - `5f19299` (PR #27): PoC P7 walk-forward ML suite and atomic UTC+7 forecast exporter
  - `e4c97d3` (PR #28): Q1 UTC+7 forecast override, Delta/PostgreSQL maintenance worker, and Sprint 3 simulator modes
  - `42484a6` (PR #29): Grafana 11 auto-provisioned dashboard, E2E demo orchestrator, and PoC P5/P6 suites
  - `0e90151` (PR #30): Grafana 11 canonical PostgreSQL datasource type acceptance in PoC P5
  - `b762529` (PR #31): Scoped Delta `OPTIMIZE`, P6 readiness barrier, and in-session Gold Delta Time-Travel
- **Target Release Tag:** `s3-poc-p5-p7-verified`
- **Executor:** TV1 (`@huavinhkhang0405`, Tech Lead)
- **Verification Date (UTC):** `2026-12-18`
- **Host & Docker Cluster Specification:**
  - Host WSL2 allocation: `6.3 GiB RAM` (`.wslconfig`: `memory=6656MB`), `1.0 GiB Swap`, 4 vCPUs, `sparseVhd=true`
  - Docker Compose V4.0 Lean Edition (`7` core service containers: `v4-kafka`, `v4-spark-master`, `v4-spark-driver`, `v4-spark-worker-1`, `v4-spark-worker-2`, `v4-postgres`, `v4-grafana`)
  - Host `/mnt/c` free disk space (post-P6 cleanup): **`15.62 GB`** (`~0.24 GB` growth across Sprint 3 runs, well above the `>= 10.0 GB` safety floor)
- **Overall Gate Summary:**
  - **PoC Suite:** **`3/3` PoC Gates PASS** (`P5`, `P6` Parts A–B, `P7` — 100% GREEN)
  - **Container Health:** **`OOMKilled=false` on `7/7` containers**, `restart_count=0` across PoC P5 and PoC P6
  - **Peak Worker RAM:** **`65.16%`** (`P5`) and **`80.67%`** (`P6`), both strictly below the **`< 85%`** threshold

---

## Executive Summary Table

| PoC Gate | Evidence Artifacts | Acceptance Thresholds | Measured Results | Peak Worker RAM | Container Health | Status |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: |
| **PoC P5** (`p5_utc7_forecast`) | `p5_utc7_forecast_metrics.json`, `p5_raw_logs.txt` | Missing forecast -> `UNKNOWN` (no negative cache); live `os.replace` drop picked up without Q1 restart; UTC+7 rollover `23:59:55+07` -> `00:00:05+07`; emergency low-VWC `< 0.18` overrides `SUFFICIENT` -> `ON`; `SALINITY_LOCKOUT` -> `OFF`; Grafana 11 live HTTP 200 (`>= 8` panels) | `3/3` pytest tests passed in `50.41s`; Grafana `11.3.0` (`v4-postgres` / `grafana-postgresql-datasource`), `v4-irrigation-salinity` (`11` panels), HTTP 200 | `65.16%` / `63.68%` (`< 85%`) | `OOMKilled=false` (`7/7`), `restart_count=0` | **PASS** |
| **PoC P6 — Part A** (Parallel Maintenance) | `p6_maint_timetravel_metrics.json`, `p6_raw_logs.txt` | `20` concurrent maintenance cycles (`OPTIMIZE` + Gold + conflicts + PG partitions; periodic `DELETE`/`VACUUM`); `0` stopped streaming queries; concurrent Q1 `p95 < 5000.0 ms`; Worker RAM `< 85%` | `20/20` cycles (`optimize_cycles=20`, `delete_cycles=3`, `vacuum_cycles=3`, `gold_daily_summary_cycles=20`, `sensor_conflicts_cycles=20`, `pg_partitions_cycles=20`); `stopped_queries_observed=0`; `gold_daily_summary_rows=446`; `sensor_conflicts_detected=6`; Q1 latency (`count=1000`): `p50=1631.279 ms`, **`p95=2852.724 ms`**, `p99=3821.819 ms` | `80.67%` / `78.86%` (`< 85%`) | `OOMKilled=false` (`7/7`), `restart_count=0` | **PASS** |
| **PoC P6 — Part B** (Gold Time-Travel) | `p6_maint_timetravel_metrics.json`, `p6_raw_logs.txt` | In-session Gold Delta restore from destructive delete back to `v0` in `< 10.0s` while Q1/Q2/Q3 remain running | `in_session_reuse=true`; `v0=26` (`446` rows) -> `v1=27` (`0` rows) -> restored `v0=26` (`446` rows) in **`9.3612s`** (`< 10.0s`); `q1_fast_path=true`, `q2_bronze_dlq=true`, `q3_silver=true` | `80.67%` / `78.86%` (`< 85%`) | `OOMKilled=false` (`7/7`), `restart_count=0` | **PASS** |
| **PoC P7** (ML Walk-Forward & 2024 Holdout) | `p7_ml_walkforward_metrics.json` | Positive `CV_Dry_SS` (2019–2023 CV) and positive Full-Year 2024 `SS`; agronomic class and quantile bucket skew `<= 70.0%`; strict single-unlock 2024 holdout | Winner: `RandomForest_Residual`; `CV_Dry_SS=+0.0262` (`0.026219`); Full-Year 2024 `SS=+0.1172` (`0.117198`); agronomic max `51.39%`, quantile max `39.52%` (both `<= 70.0%`) | N/A (offline batch) | N/A (offline batch) | **PASS** |

---

## 1. PoC P5 — UTC+7 Rollover, ML Forecast Integration & Grafana 11 Live Provisioning

- **Gate ID:** `p5_utc7_forecast`
- **Generated At (UTC):** `2026-12-18T07:42:22.210000+00:00`
- **Pytest Execution (`v4/data/poc_evidence/s3/p5_raw_logs.txt`):** `3 passed in 50.41s`
  - `v4/tests/poc/test_p5_utc7_forecast.py::test_p5_part_a_missing_forecast_unknown_and_live_atomic_drop` — **PASSED**
  - `v4/tests/poc/test_p5_utc7_forecast.py::test_p5_part_b_utc7_midnight_rollover_and_emergency_override` — **PASSED**
  - `v4/tests/poc/test_p5_utc7_forecast.py::test_p5_part_c_grafana_live_provisioning` — **PASSED**

> Note: In `test_p5_utc7_forecast.py`, `test_p5_part_c_grafana_live_provisioning` writes the final `p5_utc7_forecast_metrics.json` payload focusing on Part C and container status (`"passed": true`), while Parts A and B are verified directly in the pytest execution recorded in `p5_raw_logs.txt`.

### 1.1. Part A — Missing Forecast Fallback & Live Atomic Drop
- **Missing Forecast Behavior:** When `date=<UTC+7_date>.json` is absent under `/data/lakehouse/forecasts/`, Q1 Fast Path evaluates incoming telemetry with `UNKNOWN` forecast context (`missing_reason_code` contains `UNKNOWN`) and performs **zero negative caching** so subsequent micro-batches re-check the filesystem.
- **Live Atomic Drop (`os.replace`):** Writing a temporary forecast JSON and atomically replacing `date=<UTC+7_date>.json` via `os.replace` allows Q1 Fast Path to ingest the newly published cell forecasts on the very next `1.5s` micro-batch with **zero Spark driver/query restart** (`app_id` unchanged).

### 1.2. Part B — UTC+7 Midnight Rollover, Emergency Override & Salinity Lockout Priority
- **UTC+7 Rollover (`23:59:55+07` -> `00:00:05+07`):** Events crossing midnight in `Asia/Ho_Chi_Minh` (`UTC+7`) correctly resolve to the respective UTC+7 forecast file dates (`day D` vs. `day D+1`).
- **Local Emergency Low-VWC Override:** When `vwc < 0.18` (critical dry stress), the local safety override takes precedence over a forecast class of `SUFFICIENT`, forcing `decision = ON` (`EMERGENCY_LOW_VWC_OVERRIDE...`).
- **Salinity Lockout Highest Priority:** When high salinity triggers `SALINITY_LOCKOUT`, valve safety lockout remains the top-priority rule and forces `decision = OFF` even under dry conditions.

### 1.3. Part C — Grafana 11 Live Provisioning & Container Stability
- **Grafana Service Health (`/api/health`):** `database = "ok"`, `version = "11.3.0"`, `commit = "d9455ff7db73b694db7d412e49a68bec767f2b5a"`.
- **Datasource Provisioning:** UID `v4-postgres`, canonical Grafana 11 plugin type `grafana-postgresql-datasource`.
- **Dashboard Provisioning:** UID `v4-irrigation-salinity`, **`11` panels** (exceeding minimum threshold `>= 8`), HTTP `200` verified via Grafana API.
- **Container & Worker Resource Stability:**
  - Peak Spark Worker RAM: **`65.16%`** (`v4-spark-worker-1`) / **`63.68%`** (`v4-spark-worker-2`), strictly below `< 85%`.
  - All `7/7` containers (`v4-kafka`, `v4-spark-master`, `v4-spark-driver`, `v4-spark-worker-1`, `v4-spark-worker-2`, `v4-postgres`, `v4-grafana`) remained `status="running"`, `running=true`, `oom_killed=false`, `exit_code=0`, `restart_count=0`.

---

## 2. PoC P6 — Parallel Delta Maintenance (20 Cycles) & In-Session Gold Time-Travel

- **Gate ID:** `p6_maint_timetravel`
- **Generated At (UTC):** `2026-12-18T08:25:22.246835+00:00`
- **Pytest Execution (`v4/data/poc_evidence/s3/p6_raw_logs.txt`):** `2 passed in 787.11s (0:13:07)`
  - `v4/tests/poc/test_p6_maint_timetravel.py::test_p6_part_a_parallel_maint_20_cycles_no_q1_latency_spike` — **PASSED**
  - `v4/tests/poc/test_p6_maint_timetravel.py::test_p6_part_b_gold_time_travel_restore_under_10s` — **PASSED**

### 2.1. Part A — 20 Parallel Maintenance Cycles & Concurrent Q1 Latency
- **Bronze/Silver Readiness Barrier:** Verified before Cycle 1 (`offsets_ready=true`, `tables_flags="1:1:1:1"`, `q2_offsets={"0": 539, "1": 542, "2": 542, "3": 539}`, exceeding `expected_offsets={"0": 2, "1": 4, "2": 2, "3": 4}`).
- **Maintenance Cycle Execution (`20/20` Cycles):**
  - `cycles_completed`: **`20`**
  - `stopped_queries_observed`: **`0`**
  - Operation counts: `optimize_cycles=20`, `delete_cycles=3`, `vacuum_cycles=3`, `gold_daily_summary_cycles=20`, `sensor_conflicts_cycles=20`, `pg_partitions_cycles=20`
  - Gold & Conflict outputs: `gold_daily_summary_rows=446`, `conflict_pairs_injected=6`, `sensor_conflicts_detected=6`
  - Cycle durations (`20` cycles, seconds): Cycle 1 = `100.54s` (cold warmup + initial compaction/vacuum), Cycles 2–20 range = `17.832s` to `61.678s`, Cycle 20 = `52.829s`.
- **Concurrent Q1 Fast-Path Latency (`count=1000`, `p95_threshold_ms=5000.0`):**

| Metric | Measured Latency (`ms`) | Threshold |
| :--- | :---: | :---: |
| `min` | `375.562` | — |
| `p50` | `1631.279` | — |
| `mean` | `1661.235` | — |
| **`p95`** | **`2852.724`** | **`< 5000.0 ms` (PASS)** |
| `p99` | `3821.819` | — |
| `max` | `5066.189` | — |

- **Peak Container RAM During 20 Maintenance Cycles (`worker_ram_max_pct=85.0`):**

| Container | Peak Usage | Memory Limit | Peak % | Observed At (UTC) |
| :--- | :---: | :---: | :---: | :--- |
| `v4-kafka` | `407.9 MiB` | `768 MiB` | `53.11%` | `2026-12-18T08:18:47.049077+00:00` |
| `v4-spark-master` | `211.1 MiB` | `320 MiB` | `65.97%` | `2026-12-18T08:14:48.975322+00:00` |
| `v4-spark-driver` | `1.319 GiB` | `1.375 GiB` | `95.93%` | `2026-12-18T08:24:07.776166+00:00` |
| **`v4-spark-worker-1`** | `1.16 GiB` | `1.438 GiB` | **`80.67%`** | `2026-12-18T08:22:31.126989+00:00` |
| **`v4-spark-worker-2`** | `1.134 GiB` | `1.438 GiB` | **`78.86%`** | `2026-12-18T08:24:07.776166+00:00` |
| `v4-postgres` | `48.82 MiB` | `448 MiB` | `10.90%` | `2026-12-18T08:25:03.174872+00:00` |
| `v4-grafana` | `81.61 MiB` | `256 MiB` | `31.88%` | `2026-12-18T08:21:35.113800+00:00` |

### 2.2. Part B — In-Session Gold Delta Time-Travel Restore
- **Execution Mode:** `in_session_reuse=true` (reuses the live `maint_spark` session inside `v4-spark-driver` via `/data/lakehouse/tmp/maint_cmd.json` + `SIGUSR1`, avoiding a second JVM launch).
- **Restore Trajectory on `gold_daily_summary`:**
  - Healthy baseline version: `v0 = 26` (`r0 = 446` rows)
  - Destructive delete (`1 = 1`): `v1 = 27` (`r1_after_bad_delete = 0` rows)
  - Restored state: `restored_version = 26` (`restored_rows = 446` rows)
  - **Restore Elapsed Time:** **`9.3612s`** (`restore_max_sec = 10.0s` -> **PASS**)
- **Active Streaming Queries & Container Health Post-Restore:**
  - `active_queries`: `q1_fast_path=true`, `q2_bronze_dlq=true`, `q3_silver=true`
  - All `7/7` containers: `running=true`, `oom_killed=false`, `exit_code=0`, `restart_count=0`
  - Post-cleanup host disk (`/mnt/c`): **`15.62 GB`** free (`~0.24 GB` net disk growth).

---

## 3. PoC P7 — ML Walk-Forward (2018–2023 CV, Single 2024 Holdout Lock) & Chapter 4 Table

- **Gate ID:** `PoC P7 - Batch ML Walk-Forward Suite`
- **Horizon & Feature Contract:** `horizon_days = 1` (`swvl1` day-ahead volumetric water content), **`34` features** (`t2m`, `d2m`, `ssrd`, `tp`, `et0`, `swvl1`, `swvl2`, `swvl3`, `doy_sin`, `doy_cos`, `swvl1_lag1/2/3/7`, `swvl2_lag1`, `swvl3_lag1`, `tp_lag1/2/3`, `et0_lag1/2/3`, `tp_roll_sum_3d/7d`, `et0_roll_sum_3d/7d`, `water_balance_3d/7d`, `latitude`, `longitude`, `dist_tien_km`, `dist_hau_km`, `stl1`, `stl2`).
- **Dataset Split & Expanding Walk-Forward Protocol:**
  - **Development Period (`2018-01-08` to `2023-12-31`):** `253,344` rows across `116` ERA5-Land grid cells.
  - **Expanding CV Folds (`4` folds):**
    - `val_2020`: train `83,868` (`2018-01-08`–`2019-12-31`), val `42,456` (`2020`)
    - `val_2021`: train `126,324` (`2018-01-08`–`2020-12-31`), val `42,340` (`2021`)
    - `val_2022`: train `168,664` (`2018-01-08`–`2021-12-31`), val `42,340` (`2022`)
    - `val_2023`: train `211,004` (`2018-01-08`–`2022-12-31`), val `42,340` (`2023`)
  - **Holdout Period (`2024-01-01` to `2024-12-31`, strict single-unlock):** `42,456` full-year rows (`116` cells); `17,632` dry-season (T1–T5) rows.
- **Model Selection Criterion:** `2019-2023 Walk-Forward CV Dry Season (T1-T5) Mean Skill Score` (`CV_Dry_SS`).

### 3.1. Chapter 4 Model Comparison Table (CV & Locked 2024 Holdout)

| Model | `CV_Dry_SS` | `CV_Full_SS` | Full-Year 2024 `RMSE` | Full-Year 2024 `MAE` | Full-Year 2024 `R2` / `NSE` | Full-Year 2024 `SS` | Dry T1–T5 2024 `RMSE` | Dry T1–T5 2024 `MAE` | Dry T1–T5 2024 `R2` / `NSE` | Dry T1–T5 2024 `SS` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `Persistence` | `0.000000` | `0.000000` | `0.020530` | `0.012366` | `0.969264` | `0.000000` | `0.016831` | `0.007244` | `0.969264` | `0.000000` |
| `Ridge` (`alpha=0.1`) | `+0.016619` | `+0.081379` | `0.019682` | `0.013628` | `0.971752` | `+0.080976` | `0.017417` | `0.011937` | `0.967088` | `-0.070775` |
| `RandomForest_Direct` | `-0.060540` | `+0.088369` | `0.019261` | `0.013162` | `0.972946` | `+0.119818` | `0.017861` | `0.011347` | `0.965390` | `-0.126037` |
| **`RandomForest_Residual` (Locked Winner)** | **`+0.026219`** | **`+0.111761`** | **`0.019290`** | **`0.013002`** | **`0.972866`** | **`+0.117198`** | **`0.017847`** | **`0.011095`** | **`0.965441`** | **`-0.124360`** |

- **Locked Winner Hyperparameters (`RandomForest_Residual`):** `n_estimators=60`, `max_depth=10`, `min_samples_leaf=10`, `max_features="sqrt"`, `max_samples=0.4`.
- **Distribution & Class Skew Checks on 2024 Holdout (`42,456` samples, threshold `<= 70.0%`):**
  - **Agronomic Classes (`mad=0.28`, `fc=0.38`):** `DEFICIT = 14,017` (`33.02%`), `SUFFICIENT = 6,620` (`15.59%`), `SURPLUS = 21,819` (`51.39%`) -> max class **`51.39%`** (`skew_ok=true`).
  - **Calibrated Quantiles (`q33=0.328491`, `q67=0.417450`):** `DRY = 16,778` (`39.52%`), `NORMAL = 12,191` (`28.71%`), `WET = 13,487` (`31.77%`) -> max bucket **`39.52%`** (`skew_ok=true`).
- **Acceptance Flags (`acceptance_checks`):** `full_year_2024_ss_positive=true` (`+0.1172`), `cv_dry_ss_positive=true` (`+0.0262`), `holdout_2024_dry_ss_positive=false`, `class_skew_ok=true`, `p7_passed=true`.

### 3.2. Honest Monthly Dry-Season 2024 Diagnostics (El Nino Delayed Monsoon Analysis)

Under strict single-unlock evaluation on 2024 (zero tuning on the holdout set), `RandomForest_Residual` achieves positive skill on both `2019–2023` CV Dry Season (`+0.0262`) and Full-Year 2024 (`+0.1172`), but yields negative skill on Dry Season T1–T5 2024 (`-0.12436`). Month-by-month diagnostics explain the physical cause:

| Month (2024) | `n_samples` | `mean_tp` (mm/day) | `mean_delta_true` | `mean_delta_pred` | `pers_rmse` | `model_rmse` | `SS` |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Month 1 (Jan)** | `3,596` | `0.1923` | `-0.003683` | `-0.000197` | `0.005804` | `0.005993` | `-0.066056` |
| **Month 2 (Feb)** | `3,364` | `0.1387` | `+0.000028` | `+0.002162` | `0.004703` | `0.005257` | `-0.249399` |
| **Month 3 (Mar)** | `3,596` | `0.2915` | `+0.001205` | `+0.007172` | `0.007840` | `0.011160` | `-1.025918` |
| **Month 4 (Apr)** | `3,480` | **`0.3184`** | **`-0.001057`** | **`+0.016180`** | `0.005274` | `0.018990` | **`-11.966182`** |
| **Month 5 (May)** | `3,596` | `6.6752` | `+0.008016` | `+0.004811` | `0.035303` | `0.032039` | **`+0.176357`** |

- **Physical Interpretation:** During the severe 2024 El Nino dry season, **April 2024 (Month 4)** experienced a pronounced delayed monsoon onset (`mean_tp = 0.3184 mm/day`, `mean_delta_true = -0.001057`). Because the locked model uses only historical/current ERA5-Land observables and lacks day-ahead NWP precipitation forcing (`tp_{t+1}`), seasonal features `doy_sin` / `doy_cos` inferred climatological pre-monsoon wetting (`mean_delta_pred = +0.016180`), yielding `SS = -11.9662` in April alone. Once monsoon rainfall arrived in **May 2024 (Month 5)** (`mean_tp = 6.6752 mm/day`), skill immediately recovered to **`SS = +0.1764`**.
- **Operational Mitigation in V4:** Because `Q1 Fast Path` enforces a deterministic local safety override (`vwc < 0.18 -> ON`) and `SALINITY_LOCKOUT` (`OFF`) above any ML forecast class, this climatological pre-monsoon over-wetting bias cannot prevent emergency irrigation during real field drought events.
