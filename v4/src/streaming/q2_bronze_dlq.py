"""Q2 Bronze & DLQ: Sole DLQ writer and raw Bronze Delta Lake ingestion."""

from __future__ import annotations

import json
from typing import Any

from v4.src.streaming.contract_validator import (
    build_dlq_record,
    validate_telemetry_record,
)


def _route_bronze_and_dlq(
    batch_df: Any,
    batch_id: int,
    bronze_path: str,
    dlq_path: str,
) -> None:
    """Validate micro-batch records and write valid rows to Bronze, invalid rows to DLQ."""
    if batch_df.rdd.isEmpty():
        return

    spark = batch_df.sparkSession
    bronze_records: list[dict[str, Any]] = []
    dlq_records: list[dict[str, Any]] = []

    for row in batch_df.collect():
        raw_payload = row["raw_payload"]
        log_append_time = row["log_append_time"]
        source_topic = row["source_topic"]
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

    if bronze_records:
        bronze_df = spark.createDataFrame(bronze_records).coalesce(1)
        bronze_df.write.format("delta").mode("append").save(bronze_path)

    if dlq_records:
        dlq_df = spark.createDataFrame(dlq_records).coalesce(1)
        dlq_df.write.format("delta").mode("append").save(dlq_path)


def start_q2_bronze_dlq(
    spark: Any,
    kafka_bootstrap: str = "kafka:29092",
    topic: str = "sensor_data",
    bronze_path: str = "/data/lakehouse/delta/bronze_telemetry",
    dlq_path: str = "/data/lakehouse/delta/dlq_telemetry",
    checkpoint_dir: str = "/data/lakehouse/checkpoints/q2_bronze_dlq",
) -> Any:
    """Start the Q2 Bronze & DLQ Spark Structured Streaming query."""
    from pyspark.sql import functions as F

    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")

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
        .trigger(processingTime="10 seconds")
        .foreachBatch(lambda df, bid: _route_bronze_and_dlq(df, bid, bronze_path, dlq_path))
        .start()
    )
