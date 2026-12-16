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
from typing import Any, Iterable, Iterator, Optional

from v4.src.streaming.contract_validator import validate_telemetry_record
from v4.src.streaming.state_machine_core import (
    StationState,
    parse_utc_timestamp,
    process_station_batch,
)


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
) -> None:
    """Persist Q1 micro-batch decisions and latest station statuses to PostgreSQL."""
    if batch_df.rdd.isEmpty():
        return

    import psycopg2
    from psycopg2.extras import execute_values

    raw_rows = [row.asDict(recursive=True) for row in batch_df.collect()]
    if not raw_rows:
        return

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

    conn = psycopg2.connect(pg_dsn)
    try:
        with conn:
            with conn.cursor() as cur:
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
    finally:
        conn.close()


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
        for rec in pdf.to_dict(orient="records"):
            is_valid, _, parsed = validate_telemetry_record(
                rec["raw_payload"],
                rec["log_append_time"],
            )
            if is_valid and parsed is not None:
                parsed["kafka_offset"] = int(rec["kafka_offset"])
                parsed["kafka_partition"] = int(rec["kafka_partition"])
                events.append(parsed)

    if not events:
        return

    forecast_cache: dict[str, dict[str, Any]] = {}
    decisions = process_station_batch(
        station_state,
        events,
        forecast_dir=forecast_dir,
        forecast_cache=forecast_cache,
    )
    state.update((json.dumps(station_state.to_dict()),))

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
    kafka_bootstrap: str = "kafka:29092",
    topic: str = "sensor_data",
    checkpoint_dir: str = "/data/lakehouse/checkpoints/q1_fast_path",
    pg_dsn: Optional[str] = None,
    forecast_dir: str = "/data/lakehouse/forecasts",
) -> Any:
    """Start the Q1 Fast Path Spark Structured Streaming query."""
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

    resolved_dsn = pg_dsn or os.environ.get(
        "PG_DSN",
        "postgresql://postgres:postgres@postgres:5432/precision_ag",
    )

    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "fast")

    # Note: Q1 intentionally omits .withWatermark(...) and uses NoTimeout.
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.coalesce(
                F.col("key").cast("string"),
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
        .trigger(processingTime="1.5 seconds")
        .foreachBatch(lambda df, bid: _write_batch_to_postgres(df, bid, resolved_dsn))
        .start()
    )
