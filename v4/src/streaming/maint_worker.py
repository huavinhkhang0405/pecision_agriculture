"""Isolated Delta Lake & PostgreSQL maintenance worker.

Uses `spark.newSession()` with `spark.sql.shuffle.partitions=32`,
`spark.sql.sources.parallelPartitionDiscovery.parallelism=8`,
`spark.databricks.delta.vacuum.parallelDelete.enabled=false`, and the
`maint` FairScheduler pool so maintenance never stalls Q1 Fast Path.
"""

from __future__ import annotations

import hashlib
import logging
import posixpath
import re
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("v4.streaming.maint_worker")

DEFAULT_LAKEHOUSE_ROOT = "/data/lakehouse"
DEFAULT_DELTA_PATHS = (
    "/data/lakehouse/bronze/telemetry_raw",
    "/data/lakehouse/silver/telemetry_clean",
    "/data/lakehouse/bronze/telemetry_dlq",
)
DEFAULT_PG_MAINT_SQL_PATH = (
    Path(__file__).resolve().parents[2] / "sql" / "02_partition_maint.sql"
)
_PARTITION_NAME_RE = re.compile(r"^realtime_decisions_([0-9]{8})$")


def _create_maint_session(
    spark: Any,
    *,
    shuffle_partitions: int = 32,
    allow_short_retention_for_test: bool = False,
    retention_hours: int = 168,
) -> Any:
    """Create an isolated maintenance SparkSession with Gate 1C memory and pool caps."""
    if retention_hours < 168 and not allow_short_retention_for_test:
        raise ValueError(
            "retention_hours must be >= 168 unless allow_short_retention_for_test=True"
        )

    maint_spark = spark.newSession()
    maint_spark.conf.set("spark.sql.shuffle.partitions", str(int(shuffle_partitions)))
    maint_spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
    maint_spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
    if retention_hours < 168 and allow_short_retention_for_test:
        maint_spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", "maint")
    return maint_spark


def _reset_maint_pool(maint_spark: Any) -> None:
    """Clear the FairScheduler local pool property on a maintenance session."""
    spark_ctx = getattr(maint_spark, "sparkContext", None)
    if spark_ctx is not None:
        spark_ctx.setLocalProperty("spark.scheduler.pool", None)


def _resolve_target_date(target_date: str | None) -> str:
    """Resolve an ISO YYYY-MM-DD UTC date string (defaulting to current UTC date)."""
    if target_date is not None:
        return datetime.strptime(target_date.strip(), "%Y-%m-%d").strftime("%Y-%m-%d")
    return datetime.now(UTC).strftime("%Y-%m-%d")


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def refresh_gold_daily_summary(
    maint_spark: Any,
    silver_path: str,
    gold_summary_path: str,
    target_date: str | None = None,
) -> dict[str, Any]:
    """Aggregate daily per-station KPIs from Silver Delta into gold_daily_summary."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(maint_spark, silver_path):
        return {"status": "SKIPPED_NOT_DELTA", "rows": 0}

    from pyspark.sql import functions as F

    silver_df = maint_spark.read.format("delta").load(silver_path)
    if "event_date" not in silver_df.columns:
        if "raw_event_ts" in silver_df.columns:
            silver_df = silver_df.withColumn("event_date", F.to_date(F.col("raw_event_ts")))
        else:
            silver_df = silver_df.withColumn(
                "event_date",
                F.to_date(F.to_timestamp(F.col("raw_event_time"))),
            )

    if target_date is not None:
        resolved_date = _resolve_target_date(target_date)
        silver_df = silver_df.filter(F.col("event_date") == F.lit(resolved_date).cast("date"))

    agg_df = (
        silver_df.filter(F.col("event_date").isNotNull() & F.col("station_id").isNotNull())
        .groupBy("event_date", "station_id")
        .agg(
            F.avg("ec_w").cast("double").alias("avg_ec_w"),
            F.max("ec_w").cast("double").alias("max_ec_w"),
            F.avg("vwc").cast("double").alias("avg_vwc"),
            F.min("vwc").cast("double").alias("min_vwc"),
            F.sum(F.when(F.col("rain_flag") == F.lit(True), 1).otherwise(0))
            .cast("long")
            .alias("rain_events"),
            F.count(F.lit(1)).cast("long").alias("sample_count"),
        )
        .withColumn("updated_at", F.current_timestamp())
    )

    if hasattr(agg_df, "persist"):
        agg_df = agg_df.persist()
    try:
        row_count = int(agg_df.count())
        if row_count == 0:
            return {"status": "SKIPPED_EMPTY", "rows": 0}

        if DeltaTable.isDeltaTable(maint_spark, gold_summary_path):
            gold_tbl = DeltaTable.forPath(maint_spark, gold_summary_path)
            (
                gold_tbl.alias("target")
                .merge(
                    agg_df.alias("src"),
                    "target.event_date = src.event_date AND target.station_id = src.station_id",
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
            return {"status": "MERGED", "rows": row_count}

        (
            agg_df.write.format("delta")
            .partitionBy("event_date")
            .mode("overwrite")
            .save(gold_summary_path)
        )
        return {"status": "CREATED", "rows": row_count}
    finally:
        if hasattr(agg_df, "unpersist"):
            agg_df.unpersist()


def find_sensor_conflict_records(
    rows: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Pure-Python conflict detector: flag event_uuids with >1 distinct payload_hash."""
    grouped: dict[tuple[str, str], list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        event_uuid = row.get("event_uuid")
        if not event_uuid:
            continue
        event_date = row.get("event_date")
        if not event_date and row.get("raw_event_time"):
            event_date = str(row["raw_event_time"])[:10]
        grouped[(str(event_date or ""), str(event_uuid))].append(row)

    conflicts: list[dict[str, Any]] = []
    for (event_date, event_uuid), group_rows in sorted(grouped.items()):
        hashes: set[str] = set()
        station_id = ""
        times: list[str] = []
        for row in group_rows:
            if not station_id and row.get("station_id") is not None:
                station_id = str(row["station_id"])
            if row.get("raw_event_time") is not None:
                times.append(str(row["raw_event_time"]))
            p_hash = row.get("payload_hash")
            if not p_hash:
                raw_payload = str(row.get("raw_payload", ""))
                p_hash = hashlib.sha256(raw_payload.encode("utf-8")).hexdigest()
            hashes.add(str(p_hash))

        if len(hashes) > 1:
            conflicts.append(
                {
                    "event_date": event_date,
                    "event_uuid": event_uuid,
                    "station_id": station_id,
                    "distinct_payload_hashes": len(hashes),
                    "occurrence_count": len(group_rows),
                    "first_event_time": min(times) if times else None,
                    "last_event_time": max(times) if times else None,
                    "payload_hashes": sorted(hashes),
                }
            )
    return conflicts


def detect_sensor_conflicts(
    maint_spark: Any,
    bronze_path: str,
    conflicts_path: str,
    target_date: str | None = None,
) -> dict[str, Any]:
    """Scan Bronze Delta with minimal column projection for conflicting event_uuid payloads."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(maint_spark, bronze_path):
        return {"status": "SKIPPED_NOT_DELTA", "conflicts": 0}

    from pyspark.sql import functions as F

    resolved_date = _resolve_target_date(target_date)
    bronze_df = maint_spark.read.format("delta").load(bronze_path)
    cols = set(bronze_df.columns)

    if {"payload_hash", "event_date"}.issubset(cols):
        projected = bronze_df.select(
            F.col("event_uuid"),
            F.col("station_id"),
            F.col("raw_event_time"),
            F.col("payload_hash"),
            F.col("event_date").cast("date").alias("event_date"),
        )
    else:
        projected = bronze_df.select(
            F.col("event_uuid"),
            F.col("station_id"),
            F.col("raw_event_time"),
            F.sha2(F.col("raw_payload").cast("string"), 256).alias("payload_hash"),
            F.to_date(F.to_timestamp(F.col("raw_event_time"))).alias("event_date"),
        )

    scoped = projected.filter(
        (F.col("event_date") == F.lit(resolved_date).cast("date"))
        & F.col("event_uuid").isNotNull()
    )

    conflicts_df = (
        scoped.groupBy("event_date", "event_uuid")
        .agg(
            F.first("station_id", ignorenulls=True).alias("station_id"),
            F.countDistinct("payload_hash").cast("long").alias("distinct_payload_hashes"),
            F.count(F.lit(1)).cast("long").alias("occurrence_count"),
            F.min("raw_event_time").alias("first_event_time"),
            F.max("raw_event_time").alias("last_event_time"),
        )
        .filter(F.col("distinct_payload_hashes") > F.lit(1))
        .withColumn("detected_at", F.current_timestamp())
    )

    if hasattr(conflicts_df, "persist"):
        conflicts_df = conflicts_df.persist()
    try:
        conflict_count = int(conflicts_df.count())
        if conflict_count == 0:
            return {"status": "NO_CONFLICTS", "conflicts": 0, "target_date": resolved_date}

        if DeltaTable.isDeltaTable(maint_spark, conflicts_path):
            conflicts_tbl = DeltaTable.forPath(maint_spark, conflicts_path)
            (
                conflicts_tbl.alias("target")
                .merge(
                    conflicts_df.alias("src"),
                    "target.event_date = src.event_date AND target.event_uuid = src.event_uuid",
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
            return {"status": "MERGED", "conflicts": conflict_count, "target_date": resolved_date}

        (
            conflicts_df.write.format("delta")
            .partitionBy("event_date")
            .mode("overwrite")
            .save(conflicts_path)
        )
        return {"status": "CREATED", "conflicts": conflict_count, "target_date": resolved_date}
    finally:
        if hasattr(conflicts_df, "unpersist"):
            conflicts_df.unpersist()


def _get_partition_columns(table: Any) -> list[str]:
    """Return partition column names from a DeltaTable detail() if available."""
    if not hasattr(table, "detail"):
        return []
    detail_row = table.detail().select("partitionColumns").first()
    if detail_row is None:
        return []
    cols = detail_row[0] if isinstance(detail_row, (tuple, list)) else detail_row["partitionColumns"]
    return [str(c) for c in (cols or ())]


def run_delta_maintenance(
    spark: Any,
    delta_paths: Sequence[str] = DEFAULT_DELTA_PATHS,
    vacuum_retention_hours: int = 168,
    *,
    allow_short_retention_for_test: bool = False,
    delete_before_date: str | None = None,
    target_date: str | None = None,
    run_optimize: bool = True,
    run_vacuum: bool = True,
) -> dict[str, str]:
    """Run optional DELETE, OPTIMIZE, and VACUUM inside an isolated spark.newSession()."""
    from delta.tables import DeltaTable

    maint_spark = _create_maint_session(
        spark,
        shuffle_partitions=32,
        allow_short_retention_for_test=allow_short_retention_for_test,
        retention_hours=vacuum_retention_hours,
    )
    results: dict[str, str] = {}
    try:
        resolved_delete_date = (
            _resolve_target_date(delete_before_date) if delete_before_date is not None else None
        )
        resolved_target_date = (
            _resolve_target_date(target_date) if target_date is not None else None
        )
        for path in delta_paths:
            if not DeltaTable.isDeltaTable(maint_spark, path):
                results[path] = "SKIPPED_NOT_DELTA"
                continue

            table = DeltaTable.forPath(maint_spark, path)
            if resolved_delete_date is not None:
                tbl_cols = set(table.toDF().columns)
                if "event_date" in tbl_cols:
                    table.delete(f"event_date < DATE '{_escape_sql_literal(resolved_delete_date)}'")
            if run_optimize:
                partition_cols = _get_partition_columns(table)
                opt_builder = table.optimize()
                if resolved_target_date is not None and "event_date" in partition_cols:
                    opt_builder = opt_builder.where(
                        f"event_date = '{_escape_sql_literal(resolved_target_date)}'"
                    )
                opt_builder.executeCompaction()
            if run_vacuum:
                table.vacuum(retentionHours=vacuum_retention_hours)
            if run_optimize and run_vacuum:
                results[path] = "OPTIMIZED_AND_VACUUMED"
            elif run_optimize:
                results[path] = "OPTIMIZED"
            elif run_vacuum:
                results[path] = "VACUUMED"
            else:
                results[path] = "NOOP"
        return results
    finally:
        _reset_maint_pool(maint_spark)


def restore_gold_table_to_version(
    spark: Any,
    gold_table_path: str,
    version: int,
) -> dict[str, Any]:
    """Restore a Gold Delta table to a historical version and return timing + row count."""
    target_version = int(version)
    if target_version < 0:
        raise ValueError("version must be >= 0")

    maint_spark = _create_maint_session(spark, shuffle_partitions=32)
    try:
        started = time.monotonic()
        maint_spark.sql(
            f"RESTORE TABLE delta.`{gold_table_path}` TO VERSION AS OF {target_version}"
        )
        restored_rows = int(maint_spark.read.format("delta").load(gold_table_path).count())
        elapsed_seconds = time.monotonic() - started
        return {
            "table_path": gold_table_path,
            "restored_version": target_version,
            "restored_rows": restored_rows,
            "elapsed_seconds": round(elapsed_seconds, 4),
        }
    finally:
        _reset_maint_pool(maint_spark)


def run_pg_partition_maintenance(
    pg_dsn: str,
    *,
    retention_days: int = 3,
    lock_timeout_ms: int = 2000,
    sql_path: str | Path | None = None,
) -> dict[str, Any]:
    """Ensure UTC partitions D..D+7 exist and detach expired partitions CONCURRENTLY."""
    if int(retention_days) < 3:
        raise ValueError("retention_days must be >= 3")
    if int(lock_timeout_ms) <= 0:
        raise ValueError("lock_timeout_ms must be > 0")

    import psycopg2

    resolved_sql_path = Path(sql_path) if sql_path is not None else DEFAULT_PG_MAINT_SQL_PATH
    sql_script = resolved_sql_path.read_text(encoding="utf-8")

    conn = psycopg2.connect(pg_dsn)
    detached_partitions: list[str] = []
    fallback_detached_partitions: list[str] = []
    skipped_partitions: list[str] = []
    try:
        # PostgreSQL forbids DETACH PARTITION CONCURRENTLY inside a multi-statement txn.
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql_script)
            cur.execute(
                "SELECT partition_name FROM v4_list_detachable_partitions(%s)",
                (int(retention_days),),
            )
            candidates = [row[0] for row in cur.fetchall()]

            for part_name in candidates:
                part_str = str(part_name)
                if not _PARTITION_NAME_RE.match(part_str):
                    skipped_partitions.append(part_str)
                    continue
                cur.execute(f"SET lock_timeout = '{int(lock_timeout_ms)}ms'")
                try:
                    cur.execute(
                        f'ALTER TABLE realtime_decisions DETACH PARTITION "{part_str}" CONCURRENTLY'
                    )
                except Exception as exc:
                    pgcode = getattr(exc, "pgcode", None)
                    if pgcode == "0A000" or "default partition" in str(exc).lower():
                        # PostgreSQL 16 forbids DETACH CONCURRENTLY when a DEFAULT partition exists.
                        cur.execute(f"SET lock_timeout = '{int(lock_timeout_ms)}ms'")
                        cur.execute(
                            f'ALTER TABLE realtime_decisions DETACH PARTITION "{part_str}"'
                        )
                        fallback_detached_partitions.append(part_str)
                    else:
                        raise
                detached_partitions.append(part_str)
    finally:
        conn.close()

    return {
        "status": "OK",
        "retention_days": int(retention_days),
        "lock_timeout_ms": int(lock_timeout_ms),
        "detached_partitions": detached_partitions,
        "fallback_detached_partitions": fallback_detached_partitions,
        "skipped_partitions": skipped_partitions,
    }


def run_maintenance_cycle(
    spark: Any,
    lakehouse_root: str = DEFAULT_LAKEHOUSE_ROOT,
    *,
    bronze_path: str | None = None,
    silver_path: str | None = None,
    dlq_path: str | None = None,
    gold_summary_path: str | None = None,
    sensor_conflicts_path: str | None = None,
    target_date: str | None = None,
    retention_hours: int = 168,
    allow_short_retention_for_test: bool = False,
    delete_before_date: str | None = None,
    pg_dsn: str | None = None,
    pg_retention_days: int = 3,
    shuffle_partitions: int = 32,
    run_optimize: bool = True,
    run_vacuum: bool = True,
    vacuum_every_n: int = 1,
    cycle_index: int | None = None,
) -> dict[str, Any]:
    """Run full Sprint 3 Delta + Gold + conflict + optional PostgreSQL maintenance cycle."""
    resolved_bronze = bronze_path or posixpath.join(lakehouse_root, "bronze/telemetry_raw")
    resolved_silver = silver_path or posixpath.join(lakehouse_root, "silver/telemetry_clean")
    resolved_dlq = dlq_path or posixpath.join(posixpath.dirname(resolved_bronze), "telemetry_dlq")
    resolved_gold = gold_summary_path or posixpath.join(lakehouse_root, "gold/gold_daily_summary")
    resolved_conflicts = sensor_conflicts_path or posixpath.join(
        lakehouse_root, "gold/sensor_conflicts"
    )
    resolved_target_date = _resolve_target_date(target_date)

    effective_run_vacuum = bool(run_vacuum)
    if cycle_index is not None and int(vacuum_every_n) > 1:
        effective_run_vacuum = effective_run_vacuum and (
            int(cycle_index) == 1 or int(cycle_index) % int(vacuum_every_n) == 0
        )

    maint_spark = _create_maint_session(
        spark,
        shuffle_partitions=shuffle_partitions,
        allow_short_retention_for_test=allow_short_retention_for_test,
        retention_hours=retention_hours,
    )
    try:
        gold_summary = refresh_gold_daily_summary(
            maint_spark,
            resolved_silver,
            resolved_gold,
            target_date=resolved_target_date,
        )
        sensor_conflicts = detect_sensor_conflicts(
            maint_spark,
            resolved_bronze,
            resolved_conflicts,
            target_date=resolved_target_date,
        )
    finally:
        _reset_maint_pool(maint_spark)

    delta_tables = run_delta_maintenance(
        spark,
        delta_paths=(
            resolved_bronze,
            resolved_silver,
            resolved_dlq,
            resolved_gold,
            resolved_conflicts,
        ),
        vacuum_retention_hours=retention_hours,
        allow_short_retention_for_test=allow_short_retention_for_test,
        delete_before_date=delete_before_date,
        target_date=resolved_target_date,
        run_optimize=run_optimize,
        run_vacuum=effective_run_vacuum,
    )

    pg_result: dict[str, Any] | None = None
    if pg_dsn:
        pg_result = run_pg_partition_maintenance(
            pg_dsn,
            retention_days=pg_retention_days,
        )

    return {
        "gold_daily_summary": gold_summary,
        "sensor_conflicts": sensor_conflicts,
        "delta_tables": delta_tables,
        "pg_partitions": pg_result,
        "operations": {
            "target_date": resolved_target_date,
            "cycle_index": cycle_index,
            "optimize_ran": bool(run_optimize)
            and any(s in ("OPTIMIZED", "OPTIMIZED_AND_VACUUMED") for s in delta_tables.values()),
            "vacuum_ran": bool(effective_run_vacuum)
            and any(s in ("VACUUMED", "OPTIMIZED_AND_VACUUMED") for s in delta_tables.values()),
            "delete_ran": delete_before_date is not None
            and any(s != "SKIPPED_NOT_DELTA" for s in delta_tables.values()),
            "gold_daily_summary_ran": gold_summary.get("status") not in (None, "SKIPPED_NOT_DELTA"),
            "sensor_conflicts_ran": sensor_conflicts.get("status")
            not in (None, "SKIPPED_NOT_DELTA"),
            "pg_partitions_ran": pg_result is not None and pg_result.get("status") == "OK",
        },
    }


def run_maint_cycle(spark: Any, config: Any, **overrides: Any) -> dict[str, Any]:
    """Run maintenance cycle from AppConfig or lightweight config object."""
    bronze_path = config.bronze_path
    dlq_path = getattr(
        config,
        "dlq_path",
        posixpath.join(posixpath.dirname(bronze_path), "telemetry_dlq"),
    )
    if not hasattr(config, "lakehouse_root"):
        return run_delta_maintenance(
            spark,
            delta_paths=(bronze_path, config.silver_path, dlq_path),
        )

    allowed_override_keys = (
        "target_date",
        "delete_before_date",
        "run_optimize",
        "run_vacuum",
        "vacuum_every_n",
        "cycle_index",
    )
    forwarded = {k: overrides[k] for k in allowed_override_keys if k in overrides}

    return run_maintenance_cycle(
        spark,
        lakehouse_root=config.lakehouse_root,
        bronze_path=bronze_path,
        silver_path=config.silver_path,
        dlq_path=dlq_path,
        gold_summary_path=getattr(config, "gold_summary_path", None),
        sensor_conflicts_path=getattr(config, "sensor_conflicts_path", None),
        retention_hours=int(getattr(config, "maint_vacuum_retention_hours", 168)),
        pg_dsn=getattr(config, "postgres_dsn", None),
        pg_retention_days=int(getattr(config, "pg_partition_retention_days", 3)),
        shuffle_partitions=int(getattr(config, "maint_shuffle_partitions", 32)),
        **forwarded,
    )
