"""Single Spark Streaming entrypoint for V4.0 Lean Edition.

Coordinates Q1 (fast path), Q2 (Bronze + single DLQ owner), Q3 (Silver),
and an out-of-phase maintenance worker using ``spark.newSession()``.
"""

from __future__ import annotations

import importlib
import json
import logging
import os
import signal
import sys
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LOGGER = logging.getLogger("v4.streaming.app")


def _resolve_q3_max_bytes_per_trigger() -> str:
    """Resolve Q3 maxBytesPerTrigger with V4_Q3_MAX_BYTES_PER_TRIGGER taking precedence."""
    return (
        os.getenv("V4_Q3_MAX_BYTES_PER_TRIGGER")
        or os.getenv("Q3_MAX_BYTES_PER_TRIGGER")
        or "8m"
    )


@dataclass(frozen=True)
class AppConfig:
    """Runtime configuration loaded from environment variables."""

    spark_master_url: str = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_telemetry_topic: str = os.getenv("KAFKA_TELEMETRY_TOPIC", "sensor_data")
    kafka_dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "sensor_dlq")
    postgres_host: str = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "v4_agri")
    postgres_user: str = os.getenv("POSTGRES_USER", "agri_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "agri_pass")
    lakehouse_root: str = os.getenv("LAKEHOUSE_ROOT", "/data/lakehouse")
    fairscheduler_file: str = os.getenv("FAIRSCHEDULER_FILE", "/opt/v4/configs/fairscheduler.xml")
    q1_trigger_interval: str = os.getenv("Q1_TRIGGER_INTERVAL", "1.5 seconds")
    q2_trigger_interval: str = os.getenv("Q2_TRIGGER_INTERVAL", "30 seconds")
    q3_trigger_interval: str = os.getenv("Q3_TRIGGER_INTERVAL", "60 seconds")
    q3_max_bytes_per_trigger: str = field(default_factory=_resolve_q3_max_bytes_per_trigger)
    maint_interval_seconds: int = int(os.getenv("MAINT_INTERVAL_SECONDS", "300"))
    maint_shuffle_partitions: int = int(os.getenv("MAINT_SHUFFLE_PARTITIONS", "32"))
    maint_vacuum_retention_hours: int = int(os.getenv("MAINT_VACUUM_RETENTION_HOURS", "168"))
    pg_partition_retention_days: int = int(os.getenv("PG_PARTITION_RETENTION_DAYS", "3"))

    @property
    def bronze_path(self) -> str:
        return f"{self.lakehouse_root}/bronze/telemetry_raw"

    @property
    def silver_path(self) -> str:
        return f"{self.lakehouse_root}/silver/telemetry_clean"

    @property
    def gold_summary_path(self) -> str:
        return f"{self.lakehouse_root}/gold/gold_daily_summary"

    @property
    def sensor_conflicts_path(self) -> str:
        return f"{self.lakehouse_root}/gold/sensor_conflicts"

    @property
    def postgres_dsn(self) -> str:
        env_dsn = os.getenv("PG_DSN")
        if env_dsn:
            return env_dsn
        user = quote(str(self.postgres_user), safe="")
        password = quote(str(self.postgres_password), safe="")
        database = quote(str(self.postgres_db), safe="")
        return (
            f"postgresql://{user}:{password}@{self.postgres_host}:"
            f"{self.postgres_port}/{database}"
        )

    @property
    def checkpoints_root(self) -> str:
        return f"{self.lakehouse_root}/checkpoints"

    @property
    def forecasts_dir(self) -> str:
        return f"{self.lakehouse_root}/forecasts"


def build_spark_session(config: AppConfig) -> SparkSession:
    """Create the single shared SparkSession with Delta, RocksDB, and FAIR scheduling."""
    builder = (
        SparkSession.builder.appName("V4-PrecisionAgri-Streaming")
        .master(config.spark_master_url)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.scheduler.allocation.file", config.fairscheduler_file)
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config(
            "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled",
            "true",
        )
        .config("spark.sql.streaming.stateStore.rocksdb.compactOnCommit", "false")
        .config("spark.sql.streaming.stateStore.rocksdb.trackTotalNumberOfRows", "false")
        .config("spark.sql.streaming.stateStore.maintenanceInterval", "120s")
        .config("spark.sql.streaming.minBatchesToRetain", "10")
        .config("spark.sql.streaming.fileSink.log.compactInterval", "20")
        .config("spark.python.worker.reuse", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def _load_optional_hook(module_name: str, func_name: str) -> Callable[..., Any] | None:
    """Load an optional TV2 module hook when present, returning None if not yet merged."""
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name in (module_name, module_name.split(".")[0]):
            LOGGER.info("TV2 module %s not present yet; using fallback skeleton.", module_name)
            return None
        raise
    hook = getattr(module, func_name, None)
    if hook is None:
        LOGGER.warning("Module %s lacks %s; using fallback skeleton.", module_name, func_name)
    return hook


def _ensure_bronze_table_initialized(spark: SparkSession, bronze_path: str) -> None:
    """Create an empty Bronze Delta table if absent so Q3 fallback can attach safely."""
    if os.path.exists(os.path.join(bronze_path, "_delta_log")):
        return
    bronze_schema = StructType(
        [
            StructField("kafka_key", StringType(), True),
            StructField("raw_payload", BinaryType(), True),
            StructField("topic", StringType(), True),
            StructField("partition", IntegerType(), True),
            StructField("kafka_offset", LongType(), True),
            StructField("log_append_time", TimestampType(), True),
            StructField("ingested_at", TimestampType(), True),
        ]
    )
    empty_df = spark.createDataFrame([], schema=bronze_schema)
    empty_df.write.format("delta").mode("ignore").save(bronze_path)


def _read_kafka_stream(spark: SparkSession, config: AppConfig):
    """Read raw telemetry stream from Kafka using LogAppendTime."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_telemetry_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def start_q1_fast_path(spark: SparkSession, config: AppConfig) -> StreamingQuery:
    """Start Q1 fast path on pool 'fast' with 1.5s trigger and NO watermark."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "fast")
    try:
        hook = _load_optional_hook("streaming.q1_fast_path", "start_q1_fast_path")
        if hook is not None:
            return hook(spark, config)

        raw_df = _read_kafka_stream(spark, config).select(
            col("key").cast("string").alias("kafka_key"),
            col("value").cast("string").alias("raw_payload"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("log_append_time"),
        )

        def _noop_q1_batch(batch_df, batch_id: int) -> None:
            count = batch_df.count()
            if count > 0:
                LOGGER.debug("Q1 skeleton batch_id=%d rows=%d", batch_id, count)

        return (
            raw_df.writeStream.queryName("q1_fast_path")
            .trigger(processingTime=config.q1_trigger_interval)
            .option("checkpointLocation", f"{config.checkpoints_root}/q1_fast")
            .foreachBatch(_noop_q1_batch)
            .start()
        )
    finally:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


def start_q2_bronze_dlq(spark: SparkSession, config: AppConfig) -> StreamingQuery:
    """Start Q2 Bronze + single DLQ owner on pool 'ingest_silver' with coalesce(1)."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")
    try:
        hook = _load_optional_hook("streaming.q2_bronze_dlq", "start_q2_bronze_dlq")
        if hook is not None:
            return hook(spark, config)

        _ensure_bronze_table_initialized(spark, config.bronze_path)
        bronze_df = (
            _read_kafka_stream(spark, config)
            .select(
                col("key").cast("string").alias("kafka_key"),
                col("value").alias("raw_payload"),
                col("topic"),
                col("partition"),
                col("offset").alias("kafka_offset"),
                col("timestamp").alias("log_append_time"),
                current_timestamp().alias("ingested_at"),
            )
            .coalesce(1)
        )

        return (
            bronze_df.writeStream.queryName("q2_bronze_dlq")
            .format("delta")
            .outputMode("append")
            .trigger(processingTime=config.q2_trigger_interval)
            .option("checkpointLocation", f"{config.checkpoints_root}/q2_bronze")
            .start(config.bronze_path)
        )
    finally:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


def start_q3_silver(spark: SparkSession, config: AppConfig) -> StreamingQuery:
    """Start Q3 Silver stream on pool 'ingest_silver' with maxBytesPerTrigger=8m."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_silver")
    try:
        hook = _load_optional_hook("streaming.q3_silver", "start_q3_silver")
        if hook is not None:
            return hook(spark, config)

        _ensure_bronze_table_initialized(spark, config.bronze_path)
        silver_df = (
            spark.readStream.format("delta")
            .option("maxBytesPerTrigger", config.q3_max_bytes_per_trigger)
            .load(config.bronze_path)
        )

        return (
            silver_df.writeStream.queryName("q3_silver")
            .format("delta")
            .outputMode("append")
            .trigger(processingTime=config.q3_trigger_interval)
            .option("checkpointLocation", f"{config.checkpoints_root}/q3_silver")
            .start(config.silver_path)
        )
    finally:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


_MAINT_OPTION_KEYS = (
    "target_date",
    "delete_before_date",
    "run_optimize",
    "run_vacuum",
    "vacuum_every_n",
    "cycle_index",
)


def _consume_maint_cmd(config: AppConfig) -> dict[str, Any] | None:
    """Read and remove `{lakehouse_root}/tmp/maint_cmd.json` if present."""
    cmd_path = os.path.join(f"{config.lakehouse_root}/tmp", "maint_cmd.json")
    if not os.path.exists(cmd_path):
        return None
    try:
        with open(cmd_path, encoding="utf-8") as handle:
            parsed = json.load(handle)
    finally:
        try:
            os.unlink(cmd_path)
        except FileNotFoundError:
            pass
    return parsed if isinstance(parsed, dict) else {}


def _execute_time_travel_command(
    spark: SparkSession,
    config: AppConfig,
    cmd: dict[str, Any],
) -> dict[str, Any]:
    """Execute Gold Delta Time-Travel verify + restore inside an isolated maint session."""
    from delta.tables import DeltaTable

    maint_spark = spark.newSession()
    maint_spark.conf.set("spark.sql.shuffle.partitions", str(config.maint_shuffle_partitions))
    maint_spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
    maint_spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
    maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", "maint")
    try:
        maint_worker = importlib.import_module("streaming.maint_worker")
        gold_path = str(cmd.get("gold_path") or config.gold_summary_path)
        silver_path = str(cmd.get("silver_path") or config.silver_path)

        if not DeltaTable.isDeltaTable(maint_spark, gold_path):
            maint_worker.refresh_gold_daily_summary(maint_spark, silver_path, gold_path)

        tbl = DeltaTable.forPath(maint_spark, gold_path)
        v0 = int(tbl.history(5).select("version").collect()[0]["version"])
        r0 = int(maint_spark.read.format("delta").load(gold_path).count())
        if r0 <= 0:
            raise RuntimeError(f"Expected gold_daily_summary rows > 0 before time-travel test, got {r0}")

        tbl.delete("1 = 1")
        v1 = int(tbl.history(5).select("version").collect()[0]["version"])
        r1 = int(maint_spark.read.format("delta").load(gold_path).count())

        restored = maint_worker.restore_gold_table_to_version(maint_spark, gold_path, version=v0)
        return {
            "status": "ok",
            "action": str(cmd.get("action", "restore_gold_test")),
            "maint_shuffle_partitions": maint_spark.conf.get("spark.sql.shuffle.partitions"),
            "main_shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "time_travel": {
                "gold_path": gold_path,
                "v0": v0,
                "r0": r0,
                "v1": v1,
                "r1": r1,
                "restored": restored,
            },
        }
    finally:
        maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


def run_maint_cycle(
    spark: SparkSession,
    config: AppConfig,
    maint_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one maintenance cycle on an isolated spark.newSession() without mutating streaming state."""
    maint_spark = spark.newSession()
    maint_spark.conf.set("spark.sql.shuffle.partitions", str(config.maint_shuffle_partitions))
    maint_spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
    maint_spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
    maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", "maint")
    try:
        hook = _load_optional_hook("streaming.maint_worker", "run_maint_cycle")
        if hook is not None:
            if maint_options:
                filtered_opts = {
                    k: maint_options[k] for k in _MAINT_OPTION_KEYS if k in maint_options
                }
                result = hook(maint_spark, config, **filtered_opts)
            else:
                result = hook(maint_spark, config)
            return {
                "status": "ok",
                "delegated": True,
                "maint_shuffle_partitions": maint_spark.conf.get("spark.sql.shuffle.partitions"),
                "main_shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                "tables": result if isinstance(result, dict) else {},
            }

        # Fallback skeleton: verify isolated session config & light Delta check
        probe_count = maint_spark.range(0, 64).repartition(config.maint_shuffle_partitions).count()
        bronze_exists = os.path.exists(os.path.join(config.bronze_path, "_delta_log"))
        if bronze_exists:
            maint_spark.sql(f"OPTIMIZE delta.`{config.bronze_path}`")
        return {
            "status": "ok",
            "delegated": False,
            "maint_shuffle_partitions": maint_spark.conf.get("spark.sql.shuffle.partitions"),
            "main_shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "probe_count": probe_count,
            "bronze_optimized": bronze_exists,
        }
    finally:
        maint_spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


def _write_maint_status(config: AppConfig, summary: dict[str, Any], spark: SparkSession) -> None:
    """Atomically write latest maintenance and active-stream status under lakehouse tmp."""
    tmp_dir = f"{config.lakehouse_root}/tmp"
    os.makedirs(tmp_dir, exist_ok=True)
    status_path = os.path.join(tmp_dir, "maint_status.json")
    tmp_path = os.path.join(tmp_dir, "maint_status.json.tmp")
    payload = {
        "completed_at_utc": datetime.now(UTC).isoformat(),
        "maint": summary,
        "active_queries": {q.name: q.isActive for q in spark.streams.active if q.name},
    }
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    os.replace(tmp_path, status_path)


def _maint_loop(
    spark: SparkSession,
    config: AppConfig,
    stop_event: threading.Event,
    trigger_event: threading.Event,
) -> None:
    """Background loop invoking run_maint_cycle out-of-phase or on SIGUSR1 trigger."""
    while not stop_event.is_set():
        triggered = trigger_event.wait(timeout=config.maint_interval_seconds)
        if stop_event.is_set():
            break
        if triggered:
            trigger_event.clear()
        cmd: dict[str, Any] | None = None
        try:
            cmd = _consume_maint_cmd(config)
            if cmd and cmd.get("action") in ("restore_gold_test", "time_travel_verify"):
                summary = _execute_time_travel_command(spark, config, cmd)
            elif cmd and cmd.get("action") == "maint_cycle":
                summary = run_maint_cycle(spark, config, maint_options=cmd)
            else:
                summary = run_maint_cycle(spark, config)
            _write_maint_status(config, summary, spark)
            LOGGER.info("MAINT_CYCLE_OK summary=%s", summary)
        except Exception as exc:
            LOGGER.exception("Maintenance cycle failed; streaming queries remain running.")
            try:
                _write_maint_status(
                    config,
                    {
                        "status": "error",
                        "error": repr(exc),
                        "action": (cmd or {}).get("action", "maint_cycle"),
                    },
                    spark,
                )
            except Exception:
                LOGGER.exception("Failed writing maintenance error status.")


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    config = AppConfig()
    spark = build_spark_session(config)
    stop_event = threading.Event()
    maint_trigger_event = threading.Event()
    queries: list[StreamingQuery] = []

    def _handle_shutdown(signum: int, _frame: Any) -> None:
        LOGGER.info("Received signal %s; stopping streaming queries and maint loop.", signum)
        stop_event.set()
        maint_trigger_event.set()
        for query in queries:
            try:
                if query.isActive:
                    query.stop()
            except Exception:
                LOGGER.exception("Error stopping query %s", getattr(query, "name", "unknown"))

    def _handle_maint_trigger(signum: int, _frame: Any) -> None:
        LOGGER.info("Received signal %s; triggering immediate maintenance cycle.", signum)
        maint_trigger_event.set()

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)
    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, _handle_maint_trigger)

    queries.append(start_q1_fast_path(spark, config))
    queries.append(start_q2_bronze_dlq(spark, config))
    queries.append(start_q3_silver(spark, config))

    maint_thread = threading.Thread(
        target=_maint_loop,
        args=(spark, config, stop_event, maint_trigger_event),
        name="v4-maint-worker",
        daemon=True,
    )
    maint_thread.start()
    LOGGER.info(
        "Started %d streaming queries (main shuffle.partitions=%s, maint_interval=%ds, q3_max_bytes_per_trigger=%s).",
        len(queries),
        spark.conf.get("spark.sql.shuffle.partitions"),
        config.maint_interval_seconds,
        config.q3_max_bytes_per_trigger,
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        stop_event.set()
        maint_trigger_event.set()
        maint_thread.join(timeout=5.0)
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
