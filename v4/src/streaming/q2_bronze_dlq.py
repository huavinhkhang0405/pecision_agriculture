"""Q2 Bronze & DLQ: Sole DLQ writer and raw Bronze Delta Lake ingestion."""

from __future__ import annotations

import json
import posixpath
from collections.abc import Iterable, Mapping
from typing import Any

from .contract_validator import (
    build_dlq_record,
    validate_telemetry_record,
)


def _get_bronze_schema() -> Any:
    """Return the canonical 11-column Bronze Delta schema (lazy PySpark import)."""
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("event_uuid", StringType(), True),
            StructField("station_id", StringType(), True),
            StructField("cell_id", StringType(), True),
            StructField("raw_event_time", StringType(), True),
            StructField("log_append_time", StringType(), True),
            StructField("ec_w", DoubleType(), True),
            StructField("vwc", DoubleType(), True),
            StructField("rain_flag", BooleanType(), True),
            StructField("source_partition", LongType(), True),
            StructField("source_offset", LongType(), True),
            StructField("raw_payload", StringType(), True),
        ]
    )


def ensure_bronze_delta_table(spark: Any, bronze_path: str) -> None:
    """Idempotently initialize the 11-column Bronze Delta table if absent."""
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, bronze_path):
        return
    spark.createDataFrame([], schema=_get_bronze_schema()).write.format("delta").mode(
        "ignore"
    ).save(bronze_path)


def classify_bronze_and_dlq_records(
    rows: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Classify raw Kafka rows into valid 11-column Bronze records and DLQ records."""
    bronze_records: list[dict[str, Any]] = []
    dlq_records: list[dict[str, Any]] = []

    for row in rows:
        raw_payload = row["raw_payload"]
        log_append_time = row["log_append_time"]
        source_topic = str(row["source_topic"])
        source_partition = int(row["source_partition"])
        source_offset = int(row["source_offset"])

        is_valid, error_code, parsed = validate_telemetry_record(
            raw_payload,
            log_append_time,
        )
        if is_valid and parsed is not None:
            bronze_records.append(
                {
                    "event_uuid": str(parsed["event_uuid"]),
                    "station_id": str(parsed["station_id"]),
                    "cell_id": str(parsed["cell_id"]),
                    "raw_event_time": str(parsed["raw_event_time"]),
                    "log_append_time": str(log_append_time),
                    "ec_w": float(parsed["EC_w"]),
                    "vwc": float(parsed["VWC"]),
                    "rain_flag": bool(parsed["rain_flag"]),
                    "source_partition": source_partition,
                    "source_offset": source_offset,
                    "raw_payload": json.dumps(parsed),
                }
            )
        else:
            dlq_entry = build_dlq_record(
                error_code=error_code or "SCHEMA_VALIDATION_FAILED",
                source_topic=source_topic,
                source_partition=source_partition,
                source_offset=source_offset,
                log_append_time=log_append_time,
                raw_payload=raw_payload,
            )
            dlq_entry["raw_payload"] = (
                dlq_entry["raw_payload"]
                if isinstance(dlq_entry["raw_payload"], str)
                else json.dumps(dlq_entry["raw_payload"])
            )
            dlq_records.append(dlq_entry)

    return bronze_records, dlq_records


def _route_bronze_and_dlq(
    batch_df: Any,
    batch_id: int,
    bronze_path: str,
    dlq_path: str,
    kafka_bootstrap: str | None = None,
    kafka_dlq_topic: str | None = None,
) -> None:
    """Validate micro-batch records and write valid rows to Bronze, invalid rows to DLQ."""
    spark = batch_df.sparkSession
    spark_ctx = getattr(spark, "sparkContext", None)
    if spark_ctx is not None:
        spark_ctx.setLocalProperty("spark.scheduler.pool", "ingest_silver")

    collected = batch_df.collect()
    if not collected:
        return

    bronze_records, dlq_records = classify_bronze_and_dlq_records(collected)

    if bronze_records:
        bronze_df = spark.createDataFrame(
            bronze_records, schema=_get_bronze_schema()
        ).coalesce(1)
        bronze_df.write.format("delta").mode("append").save(bronze_path)

    if dlq_records:
        from pyspark.sql import functions as F

        dlq_df = spark.createDataFrame(dlq_records).coalesce(1)
        dlq_df.write.format("delta").mode("append").save(dlq_path)
        if kafka_bootstrap and kafka_dlq_topic:
            kafka_dlq_df = dlq_df.select(
                F.concat_ws(
                    ":",
                    F.col("source_topic"),
                    F.col("source_partition"),
                    F.col("source_offset"),
                ).alias("key"),
                F.to_json(F.struct(*[F.col(column) for column in dlq_df.columns])).alias("value"),
            )
            (
                kafka_dlq_df.write.format("kafka")
                .option("kafka.bootstrap.servers", kafka_bootstrap)
                .option("topic", kafka_dlq_topic)
                .save()
            )


def start_q2_bronze_dlq(
    spark: Any,
    config: Any = None,
    kafka_bootstrap: str | None = None,
    topic: str | None = None,
    bronze_path: str | None = None,
    dlq_path: str | None = None,
    checkpoint_dir: str | None = None,
    trigger_interval: str | None = None,
) -> Any:
    """Start the Q2 Bronze & DLQ Spark Structured Streaming query."""
    app_config = config if config is not None and not isinstance(config, str) else None
    if isinstance(config, str):
        legacy_kafka_bootstrap = config
        legacy_topic = kafka_bootstrap
        legacy_bronze_path = topic
        legacy_dlq_path = bronze_path
        legacy_checkpoint_dir = dlq_path
        kafka_bootstrap = legacy_kafka_bootstrap
        topic = legacy_topic
        bronze_path = legacy_bronze_path
        dlq_path = legacy_dlq_path
        checkpoint_dir = checkpoint_dir or legacy_checkpoint_dir

    kafka_bootstrap = (
        kafka_bootstrap
        or getattr(app_config, "kafka_bootstrap_servers", None)
        or "kafka:9092"
    )
    topic = topic or getattr(app_config, "kafka_telemetry_topic", "sensor_data")
    bronze_path = bronze_path or getattr(
        app_config,
        "bronze_path",
        "/data/lakehouse/bronze/telemetry_raw",
    )
    dlq_path = dlq_path or getattr(
        app_config,
        "dlq_path",
        posixpath.join(posixpath.dirname(bronze_path), "telemetry_dlq"),
    )
    checkpoints_root = getattr(app_config, "checkpoints_root", "/data/lakehouse/checkpoints")
    checkpoint_dir = checkpoint_dir or f"{checkpoints_root}/q2_bronze"
    trigger_interval = trigger_interval or getattr(
        app_config,
        "q2_trigger_interval",
        "30 seconds",
    )
    kafka_dlq_topic = getattr(app_config, "kafka_dlq_topic", "sensor_dlq")

    from pyspark.sql import functions as F

    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")
    ensure_bronze_delta_table(spark, bronze_path)

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("topic").alias("source_topic"),
            F.col("partition").cast("int").alias("source_partition"),
            F.col("offset").cast("long").alias("source_offset"),
            F.col("timestamp").cast("string").alias("log_append_time"),
            F.col("value").cast("string").alias("raw_payload"),
        )
    )

    return (
        kafka_df.writeStream.queryName("q2_bronze_dlq")
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime=trigger_interval)
        .foreachBatch(
            lambda df, bid: _route_bronze_and_dlq(
                df,
                bid,
                bronze_path,
                dlq_path,
                kafka_bootstrap,
                kafka_dlq_topic,
            )
        )
        .start()
    )
