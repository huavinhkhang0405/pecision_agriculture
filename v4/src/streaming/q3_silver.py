"""Q3 Silver: Deduplicated and cleaned Delta Silver ingestion from Bronze."""

from __future__ import annotations

from typing import Any


def _write_silver_batch(
    batch_df: Any,
    batch_id: int,
    silver_path: str,
) -> None:
    """Deduplicate micro-batch by event_uuid and append/merge into Delta Silver."""
    if batch_df.rdd.isEmpty():
        return

    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    cleaned_df = (
        batch_df.withColumn("raw_event_ts", F.to_timestamp("raw_event_time"))
        .withColumn("log_append_ts", F.to_timestamp("log_append_time"))
        .dropDuplicates(["event_uuid"])
    )

    spark = batch_df.sparkSession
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


def start_q3_silver(
    spark: Any,
    bronze_path: str = "/data/lakehouse/delta/bronze_telemetry",
    silver_path: str = "/data/lakehouse/delta/silver_telemetry",
    checkpoint_dir: str = "/data/lakehouse/checkpoints/q3_silver",
) -> Any:
    """Start the Q3 Silver Spark Structured Streaming query with maxBytesPerTrigger=8m."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")

    bronze_stream = (
        spark.readStream.format("delta")
        .option("maxBytesPerTrigger", "8m")
        .load(bronze_path)
    )

    return (
        bronze_stream.writeStream.queryName("q3_silver")
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="30 seconds")
        .foreachBatch(lambda df, bid: _write_silver_batch(df, bid, silver_path))
        .start()
    )
