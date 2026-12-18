"""Q3 Silver: Deduplicated and cleaned Delta Silver ingestion from Bronze."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from .q2_bronze_dlq import ensure_bronze_delta_table


def dedup_silver_records(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate Silver candidate records by event_uuid while preserving first-seen order."""
    seen: set[str] = set()
    deduped: list[dict[str, Any]] = []
    for row in rows:
        event_uuid = row.get("event_uuid")
        if not event_uuid:
            continue
        key = str(event_uuid)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(dict(row))
    return deduped


def _write_silver_batch(
    batch_df: Any,
    batch_id: int,
    silver_path: str,
) -> None:
    """Deduplicate micro-batch by event_uuid and append/merge into Delta Silver."""
    spark = batch_df.sparkSession
    spark_ctx = getattr(spark, "sparkContext", None)
    if spark_ctx is not None:
        spark_ctx.setLocalProperty("spark.scheduler.pool", "ingest_silver")

    persisted = batch_df.persist()
    try:
        if persisted.rdd.isEmpty():
            return

        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        cleaned_df = (
            persisted.withColumn("raw_event_ts", F.to_timestamp("raw_event_time"))
            .withColumn("log_append_ts", F.to_timestamp("log_append_time"))
            .dropDuplicates(["event_uuid"])
        )

        if DeltaTable.isDeltaTable(spark, silver_path):
            silver_tbl = DeltaTable.forPath(spark, silver_path)
            (
                silver_tbl.alias("target")
                .merge(cleaned_df.alias("src"), "target.event_uuid = src.event_uuid")
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            cleaned_df.coalesce(1).write.format("delta").mode("append").save(silver_path)
    finally:
        persisted.unpersist()


def start_q3_silver(
    spark: Any,
    config: Any = None,
    bronze_path: str | None = None,
    silver_path: str | None = None,
    checkpoint_dir: str | None = None,
    trigger_interval: str | None = None,
    max_bytes_per_trigger: str | None = None,
) -> Any:
    """Start the Q3 Silver Spark Structured Streaming query with maxBytesPerTrigger=8m."""
    app_config = config if config is not None and not isinstance(config, str) else None
    if isinstance(config, str):
        legacy_bronze_path = config
        legacy_silver_path = bronze_path
        legacy_checkpoint_dir = silver_path
        bronze_path = legacy_bronze_path
        silver_path = legacy_silver_path
        checkpoint_dir = checkpoint_dir or legacy_checkpoint_dir

    bronze_path = bronze_path or getattr(
        app_config,
        "bronze_path",
        "/data/lakehouse/bronze/telemetry_raw",
    )
    silver_path = silver_path or getattr(
        app_config,
        "silver_path",
        "/data/lakehouse/silver/telemetry_clean",
    )
    checkpoints_root = getattr(app_config, "checkpoints_root", "/data/lakehouse/checkpoints")
    checkpoint_dir = checkpoint_dir or f"{checkpoints_root}/q3_silver"
    trigger_interval = trigger_interval or getattr(
        app_config,
        "q3_trigger_interval",
        "60 seconds",
    )
    max_bytes_per_trigger = max_bytes_per_trigger or getattr(
        app_config,
        "q3_max_bytes_per_trigger",
        "8m",
    )

    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")
    ensure_bronze_delta_table(spark, bronze_path)

    bronze_stream = (
        spark.readStream.format("delta")
        .option("maxBytesPerTrigger", max_bytes_per_trigger)
        .load(bronze_path)
    )

    return (
        bronze_stream.writeStream.queryName("q3_silver")
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime=trigger_interval)
        .foreachBatch(lambda df, bid: _write_silver_batch(df, bid, silver_path))
        .start()
    )
