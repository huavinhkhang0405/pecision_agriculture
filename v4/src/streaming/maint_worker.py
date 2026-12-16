"""Isolated Delta Lake & PostgreSQL maintenance worker.

Uses `spark.newSession()` with `spark.sql.shuffle.partitions=32` and the
`maint` FairScheduler pool so maintenance never stalls Q1 Fast Path.
"""

from __future__ import annotations

import posixpath
from collections.abc import Sequence
from typing import Any


DEFAULT_DELTA_PATHS = (
    "/data/lakehouse/bronze/telemetry_raw",
    "/data/lakehouse/silver/telemetry_clean",
    "/data/lakehouse/bronze/telemetry_dlq",
)


def run_delta_maintenance(
    spark: Any,
    delta_paths: Sequence[str] = DEFAULT_DELTA_PATHS,
    vacuum_retention_hours: int = 168,
) -> dict[str, str]:
    """Run OPTIMIZE and VACUUM inside an isolated spark.newSession()."""
    from delta.tables import DeltaTable

    maint_spark = spark.newSession()
    maint_spark.conf.set("spark.sql.shuffle.partitions", "32")
    maint_spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
    maint_spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
    maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", "maint")

    results: dict[str, str] = {}
    for path in delta_paths:
        if not DeltaTable.isDeltaTable(maint_spark, path):
            results[path] = "SKIPPED_NOT_DELTA"
            continue

        table = DeltaTable.forPath(maint_spark, path)
        table.optimize().executeCompaction()
        table.vacuum(retentionHours=vacuum_retention_hours)
        results[path] = "OPTIMIZED_AND_VACUUMED"

    return results


def run_maint_cycle(spark: Any, config: Any) -> dict[str, str]:
    """Run maintenance for the configured Bronze, Silver, and DLQ Delta paths."""
    bronze_path = config.bronze_path
    dlq_path = getattr(
        config,
        "dlq_path",
        posixpath.join(posixpath.dirname(bronze_path), "telemetry_dlq"),
    )
    return run_delta_maintenance(
        spark,
        delta_paths=(bronze_path, config.silver_path, dlq_path),
    )
