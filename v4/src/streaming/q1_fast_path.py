"""Q1 Fast Path: Stateful irrigation decision stream writing to PostgreSQL 16.

Design invariants (Sprint 1 / Gate 1B):
- Reads Kafka `sensor_data` without `.withWatermark(...)`.
- Uses `GroupStateTimeout.NoTimeout` in `applyInPandasWithState` and delegates
  all state transitions to pure-Python `state_machine_core.py`.
- Never writes to DLQ (Q2 is the sole DLQ owner).
- Pre-deduplicates `station_current_status` rows by `station_id` keeping
  the latest non-late `(raw_event_time, kafka_partition, kafka_offset)` row
  before `execute_values` to prevent PostgreSQL `CardinalityViolation`.
- Inserts into `realtime_decisions` using
  `ON CONFLICT (event_uuid, event_time) DO NOTHING`.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Iterator
from contextlib import suppress
from pathlib import Path
from typing import Any
from urllib.parse import quote

import yaml

from .contract_validator import validate_telemetry_record
from .state_machine_core import (
    StationState,
    parse_utc_timestamp,
    process_station_batch,
)

_FORECAST_CACHE: dict[Any, Any] = {}
_AGRONOMIC_PARAMS: dict[str, float] | None = None
_DEFAULT_AGRONOMIC_PATH = (
    Path(__file__).resolve().parents[2] / "configs" / "agronomic_angiang_dongthap.yaml"
)
_PG_CONN: Any = None
_PG_DSN: str | None = None


def _load_agronomic_params(config_path: Path = _DEFAULT_AGRONOMIC_PATH) -> dict[str, float]:
    """Load and cache agronomic thresholds from YAML with safe fallback defaults."""
    global _AGRONOMIC_PARAMS
    if _AGRONOMIC_PARAMS is not None:
        return _AGRONOMIC_PARAMS

    params = {
        "vwc_emergency": 0.18,
        "vwc_mad": 0.28,
        "vwc_fc": 0.38,
        "vwc_saturation": 0.52,
        "ec_w_safe_max": 1.5,
        "ec_w_lockout": 3.0,
        "ec_e_72h_lockout": 3.0,
        "target_vwc_max": 0.50,
    }
    try:
        if config_path.is_file():
            data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
            theta = data.get("theta_thresholds", {})
            salinity = data.get("salinity_thresholds", {})
            leaching = data.get("salinity_leaching_rules", {})
            if "pwp" in theta:
                params["vwc_emergency"] = float(theta["pwp"]["value"])
            if "mad" in theta:
                params["vwc_mad"] = float(theta["mad"]["value"])
            if "fc" in theta:
                params["vwc_fc"] = float(theta["fc"]["value"])
            if "saturation" in theta:
                params["vwc_saturation"] = float(theta["saturation"]["value"])
            if "ec_w_safe_max" in salinity:
                params["ec_w_safe_max"] = float(salinity["ec_w_safe_max"]["value"])
            if "ec_w_lockout" in salinity:
                params["ec_w_lockout"] = float(salinity["ec_w_lockout"]["value"])
            if "ec_e_72h_lockout" in salinity:
                params["ec_e_72h_lockout"] = float(salinity["ec_e_72h_lockout"]["value"])
            if "target_vwc_max" in leaching:
                params["target_vwc_max"] = float(leaching["target_vwc_max"])
    except (OSError, yaml.YAMLError, KeyError, TypeError, ValueError):
        pass  # Fall back to safe hardcoded agronomic defaults if config is unavailable.

    _AGRONOMIC_PARAMS = params
    return _AGRONOMIC_PARAMS


def _close_cached_pg_connection() -> None:
    """Close and clear the cached Q1 PostgreSQL connection if present."""
    global _PG_CONN, _PG_DSN
    if _PG_CONN is not None:
        with suppress(Exception):
            _PG_CONN.close()
        _PG_CONN = None
        _PG_DSN = None


def _get_pg_connection(pg_dsn: str) -> Any:
    """Return a persistent psycopg2 connection for Q1, reconnecting if closed or stale."""
    global _PG_CONN, _PG_DSN
    import psycopg2

    if _PG_CONN is None or getattr(_PG_CONN, "closed", 1) != 0 or _PG_DSN != pg_dsn:
        _close_cached_pg_connection()
        _PG_CONN = psycopg2.connect(pg_dsn)
        _PG_DSN = pg_dsn
    return _PG_CONN


def pre_dedup_station_latest(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the latest non-late row per station using partition-scoped Kafka offsets."""
    latest_by_station: dict[str, tuple[float, int, int, dict[str, Any]]] = {}
    for row in rows:
        if row.get("ignored_late", False):
            continue
        station_id = str(row["station_id"])
        ts_epoch = parse_utc_timestamp(row["raw_event_time"]).timestamp()
        partition = int(row.get("kafka_partition", 0))
        offset = int(row.get("kafka_offset", 0))
        candidate_key = (ts_epoch, partition, offset)
        existing = latest_by_station.get(station_id)
        if existing is None or candidate_key > (existing[0], existing[1], existing[2]):
            latest_by_station[station_id] = (ts_epoch, partition, offset, row)
    return [entry[3] for entry in latest_by_station.values()]


def _write_batch_to_postgres(
    batch_df: Any,
    batch_id: int,
    pg_dsn: str,
    reuse_conn: bool = False,
) -> None:
    """Persist Q1 micro-batch decisions and latest station statuses to PostgreSQL."""
    spark_session = getattr(batch_df, "sparkSession", None)
    spark_ctx = getattr(spark_session, "sparkContext", None)
    if spark_ctx is not None:
        spark_ctx.setLocalProperty("spark.scheduler.pool", "fast")

    collected = batch_df.collect()
    if not collected:
        return

    import psycopg2
    from psycopg2.extras import execute_values

    raw_rows = [row.asDict(recursive=False) for row in collected]

    decision_tuples = [
        (
            r["event_uuid"],
            r["station_id"],
            r["raw_event_time"],
            r["raw_command"],
            r["raw_command"],
            float(r["ec_w"]),
            float(r["ec_e_72h"]),
            float(r["vwc"]),
            r["decision_reason"],
        )
        for r in raw_rows
    ]

    # Pre-dedup by station_id before UPSERT to prevent CardinalityViolation.
    latest_rows = pre_dedup_station_latest(raw_rows)
    status_tuples = [
        (
            r["station_id"],
            r["raw_event_time"],
            r["raw_command"],
            r["raw_command"],
            float(r["ec_w"]),
            float(r["ec_e_72h"]),
            float(r["vwc"]),
        )
        for r in latest_rows
    ]

    def _execute_writes(conn: Any) -> None:
        with conn, conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO realtime_decisions (
                    event_uuid,
                    station_id,
                    event_time,
                    decision,
                    valve_status,
                    ec_w,
                    ec_e_72h,
                    vwc,
                    reason_code
                ) VALUES %s
                ON CONFLICT (event_uuid, event_time) DO NOTHING
                """,
                decision_tuples,
            )
            if status_tuples:
                execute_values(
                    cur,
                    """
                    INSERT INTO station_current_status (
                        station_id,
                        last_event_time,
                        decision,
                        valve_status,
                        ec_w,
                        ec_e_72h,
                        vwc,
                        updated_at
                    ) VALUES %s
                    ON CONFLICT (station_id) DO UPDATE SET
                        last_event_time = EXCLUDED.last_event_time,
                        decision = EXCLUDED.decision,
                        valve_status = EXCLUDED.valve_status,
                        ec_w = EXCLUDED.ec_w,
                        ec_e_72h = EXCLUDED.ec_e_72h,
                        vwc = EXCLUDED.vwc,
                        updated_at = NOW()
                    WHERE station_current_status.last_event_time IS NULL
                       OR EXCLUDED.last_event_time >= station_current_status.last_event_time
                    """,
                    status_tuples,
                    template="(%s, %s, %s, %s, %s, %s, %s, NOW())",
                )

    if not reuse_conn:
        conn = psycopg2.connect(pg_dsn)
        try:
            _execute_writes(conn)
        finally:
            conn.close()
        return

    for attempt in range(2):
        conn = _get_pg_connection(pg_dsn)
        try:
            _execute_writes(conn)
            return
        except Exception:
            _close_cached_pg_connection()
            if attempt == 1:
                raise


def _stateful_station_eval(
    key: tuple[str],
    pdf_iter: Iterator[Any],
    state: Any,
    forecast_dir: str,
) -> Iterator[Any]:
    """Pandas state function invoked by Spark applyInPandasWithState."""
    import pandas as pd

    station_id = key[0]
    if state.exists:
        station_state = StationState.from_dict(json.loads(state.get[0]))
    else:
        station_state = StationState(station_id=station_id)

    events: list[dict[str, Any]] = []
    for pdf in pdf_iter:
        for raw_payload, log_append_time, kafka_partition, kafka_offset in zip(
            pdf["raw_payload"],
            pdf["log_append_time"],
            pdf["kafka_partition"],
            pdf["kafka_offset"],
        ):
            is_valid, _, parsed = validate_telemetry_record(
                raw_payload,
                log_append_time,
            )
            if is_valid and parsed is not None:
                parsed["kafka_offset"] = int(kafka_offset)
                parsed["kafka_partition"] = int(kafka_partition)
                events.append(parsed)

    if not events:
        return

    agronomic_params = _load_agronomic_params()
    decisions = process_station_batch(
        station_state,
        events,
        forecast_dir=forecast_dir,
        forecast_cache=_FORECAST_CACHE,
        **agronomic_params,
    )
    state.update((json.dumps(station_state.to_dict(), separators=(",", ":")),))

    out_rows = [
        {
            "event_uuid": d.event_uuid,
            "station_id": d.station_id,
            "cell_id": d.cell_id,
            "raw_event_time": d.raw_event_time,
            "kafka_partition": d.kafka_partition,
            "kafka_offset": d.kafka_offset,
            "raw_command": d.raw_command,
            "decision_reason": d.decision_reason,
            "ec_w": d.ec_w,
            "ec_e_72h": d.ec_e_72h,
            "vwc": d.vwc,
            "rain_flag": d.rain_flag,
            "ignored_late": d.ignored_late,
        }
        for d in decisions
    ]
    yield pd.DataFrame(out_rows)


def start_q1_fast_path(
    spark: Any,
    config: Any = None,
    topic: str | None = None,
    checkpoint_dir: str | None = None,
    pg_dsn: str | None = None,
    forecast_dir: str | None = None,
    kafka_bootstrap: str | None = None,
    trigger_interval: str | None = None,
) -> Any:
    """Start the Q1 Fast Path Spark Structured Streaming query."""
    app_config = config if config is not None and not isinstance(config, str) else None
    kafka_bootstrap = (
        kafka_bootstrap
        or (config if isinstance(config, str) else None)
        or getattr(app_config, "kafka_bootstrap_servers", None)
        or "kafka:9092"
    )
    topic = topic or getattr(app_config, "kafka_telemetry_topic", "sensor_data")
    checkpoints_root = getattr(app_config, "checkpoints_root", "/data/lakehouse/checkpoints")
    checkpoint_dir = checkpoint_dir or f"{checkpoints_root}/q1_fast"
    forecast_dir = forecast_dir or getattr(
        app_config,
        "forecasts_dir",
        "/data/lakehouse/forecasts",
    )
    trigger_interval = trigger_interval or getattr(
        app_config,
        "q1_trigger_interval",
        "1.5 seconds",
    )

    config_dsn = None
    if app_config is not None:
        user = quote(str(app_config.postgres_user), safe="")
        password = quote(str(app_config.postgres_password), safe="")
        database = quote(str(app_config.postgres_db), safe="")
        config_dsn = (
            f"postgresql://{user}:{password}@{app_config.postgres_host}:"
            f"{app_config.postgres_port}/{database}"
        )
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    resolved_dsn = (
        pg_dsn
        or os.environ.get("PG_DSN")
        or config_dsn
        or "postgresql://agri_user:agri_pass@postgres:5432/v4_agri"
    )

    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "fast")

    # Note: Q1 intentionally omits .withWatermark(...) and uses NoTimeout.
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("kafka.fetch.max.wait.ms", "50")
        .load()
        .select(
            F.coalesce(
                F.when(F.length(F.col("key").cast("string")) > 0, F.col("key").cast("string")),
                F.get_json_object(F.col("value").cast("string"), "$.station_id"),
            ).alias("station_id"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("timestamp").cast("string").alias("log_append_time"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("long").alias("kafka_offset"),
        )
        .filter(F.col("station_id").isNotNull())
    )

    output_schema = StructType(
        [
            StructField("event_uuid", StringType(), False),
            StructField("station_id", StringType(), False),
            StructField("cell_id", StringType(), False),
            StructField("raw_event_time", StringType(), False),
            StructField("kafka_partition", LongType(), False),
            StructField("kafka_offset", LongType(), False),
            StructField("raw_command", StringType(), False),
            StructField("decision_reason", StringType(), False),
            StructField("ec_w", DoubleType(), False),
            StructField("ec_e_72h", DoubleType(), False),
            StructField("vwc", DoubleType(), False),
            StructField("rain_flag", BooleanType(), False),
            StructField("ignored_late", BooleanType(), False),
        ]
    )
    state_schema = StructType([StructField("state_json", StringType(), False)])

    decisions_df = kafka_df.groupBy("station_id").applyInPandasWithState(
        lambda k, pdf_iter, st: _stateful_station_eval(k, pdf_iter, st, forecast_dir),
        outputStructType=output_schema,
        stateStructType=state_schema,
        outputMode="append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )

    return (
        decisions_df.writeStream.queryName("q1_fast_path")
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime=trigger_interval)
        .foreachBatch(lambda df, bid: _write_batch_to_postgres(df, bid, resolved_dsn, reuse_conn=True))
        .start()
    )
