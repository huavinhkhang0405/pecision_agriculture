"""Isolated Delta Lake & PostgreSQL maintenance worker.

Uses `spark.newSession()` with `spark.sql.shuffle.partitions=32` and the
`maint` FairScheduler pool so maintenance never stalls Q1 Fast Path.
"""

from __future__ import annotations

from typing import Any, Sequence


DEFAULT_DELTA_PATHS = (
    "/data/lakehouse/delta/bronze_telemetry",
    "/data/lakehouse/delta/silver_telemetry",
    "/data/lakehouse/delta/dlq_telemetry",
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
