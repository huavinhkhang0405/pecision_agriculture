"""Unit tests for full Delta maintenance, sensor_conflicts, time-travel, and PG partitions."""

from __future__ import annotations

import hashlib
import importlib
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Self

import pytest

from v4.src.streaming import maint_worker


class _FakeConf:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def set(self, key: str, value: str) -> None:
        self.values[key] = value


class _FakeSparkContext:
    def __init__(self) -> None:
        self.local_properties: list[tuple[str, str | None]] = []

    def setLocalProperty(self, key: str, value: str | None) -> None:
        self.local_properties.append((key, value))


class _FakeDF:
    def __init__(self, row_count: int = 12) -> None:
        self._row_count = row_count

    def count(self) -> int:
        return self._row_count


class _FakeReader:
    def __init__(self, row_count: int = 12) -> None:
        self._row_count = row_count
        self.loaded_paths: list[str] = []

    def format(self, fmt: str) -> _FakeReader:
        assert fmt == "delta"
        return self

    def load(self, path: str) -> _FakeDF:
        self.loaded_paths.append(path)
        return _FakeDF(self._row_count)


class _FakeSparkSession:
    def __init__(self) -> None:
        self.conf = _FakeConf()
        self.sparkContext = _FakeSparkContext()
        self.sql_queries: list[str] = []
        self.read = _FakeReader()
        self.child_sessions: list[_FakeSparkSession] = []

    def newSession(self) -> _FakeSparkSession:
        child = _FakeSparkSession()
        self.child_sessions.append(child)
        return child

    def sql(self, query: str) -> _FakeDF:
        self.sql_queries.append(query)
        return _FakeDF(0)


def test_maint_session_enforces_gate1c_isolation_and_retention_guard() -> None:
    root_spark = _FakeSparkSession()
    maint_spark = maint_worker._create_maint_session(root_spark)

    assert len(root_spark.child_sessions) == 1
    assert maint_spark is root_spark.child_sessions[0]
    assert maint_spark.conf.values["spark.sql.shuffle.partitions"] == "32"
    assert (
        maint_spark.conf.values["spark.sql.sources.parallelPartitionDiscovery.parallelism"]
        == "8"
    )
    assert maint_spark.conf.values["spark.databricks.delta.vacuum.parallelDelete.enabled"] == "false"
    assert maint_spark.sparkContext.local_properties == [("spark.scheduler.pool", "maint")]

    maint_worker._reset_maint_pool(maint_spark)
    assert maint_spark.sparkContext.local_properties[-1] == ("spark.scheduler.pool", None)

    with pytest.raises(ValueError, match="retention_hours must be >= 168"):
        maint_worker._create_maint_session(root_spark, retention_hours=24)

    short_test = maint_worker._create_maint_session(
        root_spark,
        retention_hours=0,
        allow_short_retention_for_test=True,
    )
    assert short_test.conf.values["spark.databricks.delta.retentionDurationCheck.enabled"] == "false"


def test_find_sensor_conflict_records_flags_only_mismatched_payload_hashes() -> None:
    p_a = '{"EC_w":0.8,"VWC":0.30}'
    p_b = '{"EC_w":1.4,"VWC":0.25}'
    h_a = hashlib.sha256(p_a.encode("utf-8")).hexdigest()
    h_b = hashlib.sha256(p_b.encode("utf-8")).hexdigest()

    rows = [
        # Identical duplicate -> NOT a conflict
        {
            "event_uuid": "uuid-dup",
            "station_id": "STN_001",
            "raw_event_time": "2026-12-18T00:00:00Z",
            "payload_hash": h_a,
            "event_date": "2026-12-18",
        },
        {
            "event_uuid": "uuid-dup",
            "station_id": "STN_001",
            "raw_event_time": "2026-12-18T00:00:00Z",
            "payload_hash": h_a,
            "event_date": "2026-12-18",
        },
        # Conflicting payloads for same event_uuid -> flagged
        {
            "event_uuid": "uuid-conflict",
            "station_id": "STN_002",
            "raw_event_time": "2026-12-18T00:01:00Z",
            "payload_hash": h_a,
            "event_date": "2026-12-18",
        },
        {
            "event_uuid": "uuid-conflict",
            "station_id": "STN_002",
            "raw_event_time": "2026-12-18T00:01:00Z",
            "payload_hash": h_b,
            "event_date": "2026-12-18",
        },
    ]

    conflicts = maint_worker.find_sensor_conflict_records(rows)
    assert len(conflicts) == 1
    assert conflicts[0]["event_uuid"] == "uuid-conflict"
    assert conflicts[0]["station_id"] == "STN_002"
    assert conflicts[0]["distinct_payload_hashes"] == 2
    assert conflicts[0]["occurrence_count"] == 2


def test_restore_gold_table_to_version_contract() -> None:
    root_spark = _FakeSparkSession()
    result = maint_worker.restore_gold_table_to_version(
        root_spark,
        "/data/lakehouse/gold/gold_daily_summary",
        version=3,
    )

    child = root_spark.child_sessions[0]
    assert child.sql_queries == [
        "RESTORE TABLE delta.`/data/lakehouse/gold/gold_daily_summary` TO VERSION AS OF 3"
    ]
    assert child.read.loaded_paths == ["/data/lakehouse/gold/gold_daily_summary"]
    assert child.sparkContext.local_properties == [
        ("spark.scheduler.pool", "maint"),
        ("spark.scheduler.pool", None),
    ]
    assert result["restored_version"] == 3
    assert result["restored_rows"] == 12
    assert result["elapsed_seconds"] >= 0.0

    with pytest.raises(ValueError, match="version must be >= 0"):
        maint_worker.restore_gold_table_to_version(root_spark, "/tmp/gold", version=-1)


def test_run_pg_partition_maintenance_autocommit_lock_timeout_and_guard(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    executed: list[tuple[str, Any]] = []
    fake_sql = tmp_path / "02_partition_maint.sql"
    fake_sql.write_text("-- noop sql", encoding="utf-8")

    class _FakeCursor:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, query: str, params: Any = None) -> None:
            executed.append((query, params))

        def fetchall(self) -> list[tuple[str]]:
            return [
                ("realtime_decisions_20261210",),
                ("realtime_decisions_default",),  # must be skipped by regex guard
            ]

    class _FakeConn:
        def __init__(self) -> None:
            self.autocommit = False
            self.closed = False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def close(self) -> None:
            self.closed = True

    conn = _FakeConn()
    psycopg2 = ModuleType("psycopg2")
    psycopg2.connect = lambda dsn: conn  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)

    with pytest.raises(ValueError, match="retention_days must be >= 3"):
        maint_worker.run_pg_partition_maintenance("postgresql://test", retention_days=2)

    res = maint_worker.run_pg_partition_maintenance(
        "postgresql://test",
        retention_days=3,
        lock_timeout_ms=2000,
        sql_path=fake_sql,
    )

    assert conn.autocommit is True
    assert conn.closed is True
    assert res["detached_partitions"] == ["realtime_decisions_20261210"]
    assert res["skipped_partitions"] == ["realtime_decisions_default"]
    assert ("SET lock_timeout = '2000ms'", None) in executed
    assert (
        'ALTER TABLE realtime_decisions DETACH PARTITION "realtime_decisions_20261210" CONCURRENTLY',
        None,
    ) in executed
    assert not any("realtime_decisions_default" in q for q, _ in executed)


def test_run_pg_partition_maintenance_falls_back_when_default_partition_exists(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    executed: list[str] = []
    fake_sql = tmp_path / "02_partition_maint.sql"
    fake_sql.write_text("-- noop sql", encoding="utf-8")

    class _DefaultPartitionError(Exception):
        pgcode = "0A000"

    class _FakeCursor:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, query: str, params: Any = None) -> None:
            executed.append(query)
            if "CONCURRENTLY" in query:
                raise _DefaultPartitionError(
                    "cannot detach partitions concurrently when a default partition exists"
                )

        def fetchall(self) -> list[tuple[str]]:
            return [("realtime_decisions_20261210",)]

    class _FakeConn:
        def __init__(self) -> None:
            self.autocommit = False
            self.closed = False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def close(self) -> None:
            self.closed = True

    conn = _FakeConn()
    psycopg2 = ModuleType("psycopg2")
    psycopg2.connect = lambda dsn: conn  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)

    res = maint_worker.run_pg_partition_maintenance(
        "postgresql://test",
        retention_days=3,
        lock_timeout_ms=2000,
        sql_path=fake_sql,
    )

    assert conn.autocommit is True
    assert conn.closed is True
    assert res["detached_partitions"] == ["realtime_decisions_20261210"]
    assert res["fallback_detached_partitions"] == ["realtime_decisions_20261210"]
    assert (
        'ALTER TABLE realtime_decisions DETACH PARTITION "realtime_decisions_20261210"'
        in executed
    )
    assert executed.count("SET lock_timeout = '2000ms'") == 2


def test_run_maintenance_cycle_handles_uninitialized_delta_tables(monkeypatch: Any) -> None:
    root_spark = _FakeSparkSession()

    delta_pkg = ModuleType("delta")
    delta_tables_mod = ModuleType("delta.tables")

    class _FakeDeltaTable:
        @staticmethod
        def isDeltaTable(spark: Any, path: str) -> bool:
            return False

    delta_tables_mod.DeltaTable = _FakeDeltaTable  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "delta", delta_pkg)
    monkeypatch.setitem(sys.modules, "delta.tables", delta_tables_mod)

    summary = maint_worker.run_maintenance_cycle(root_spark, lakehouse_root="/tmp/lh")
    assert summary["gold_daily_summary"] == {"status": "SKIPPED_NOT_DELTA", "rows": 0}
    assert summary["sensor_conflicts"] == {"status": "SKIPPED_NOT_DELTA", "conflicts": 0}
    assert all(status == "SKIPPED_NOT_DELTA" for status in summary["delta_tables"].values())
    assert summary["pg_partitions"] is None
    assert summary["operations"]["optimize_ran"] is False
    assert summary["operations"]["vacuum_ran"] is False


def test_run_delta_maintenance_scopes_optimize_to_partitioned_event_date(monkeypatch: Any) -> None:
    root_spark = _FakeSparkSession()
    partition_map = {
        "/data/lakehouse/bronze/telemetry_raw": [],
        "/data/lakehouse/gold/gold_daily_summary": ["event_date"],
    }
    recorded_ops: list[tuple[str, str | None, bool]] = []

    class _FakeOptimizeBuilder:
        def __init__(self, path: str) -> None:
            self.path = path
            self.where_expr: str | None = None

        def where(self, expr: str) -> Self:
            self.where_expr = expr
            return self

        def executeCompaction(self) -> None:
            recorded_ops.append((self.path, self.where_expr, False))

    class _FakeDetailDF:
        def __init__(self, cols: list[str]) -> None:
            self._cols = cols

        def select(self, _col: str) -> Self:
            return self

        def first(self) -> tuple[list[str]]:
            return (self._cols,)

    class _FakeDeltaTable:
        def __init__(self, path: str) -> None:
            self.path = path

        @staticmethod
        def isDeltaTable(_spark: Any, _path: str) -> bool:
            return True

        @classmethod
        def forPath(cls, _spark: Any, path: str) -> _FakeDeltaTable:
            return cls(path)

        def detail(self) -> _FakeDetailDF:
            return _FakeDetailDF(partition_map[self.path])

        def optimize(self) -> _FakeOptimizeBuilder:
            return _FakeOptimizeBuilder(self.path)

        def vacuum(self, retentionHours: int = 168) -> None:
            recorded_ops.append((self.path, f"VACUUM:{retentionHours}", True))

    delta_pkg = ModuleType("delta")
    delta_tables_mod = ModuleType("delta.tables")
    delta_tables_mod.DeltaTable = _FakeDeltaTable  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "delta", delta_pkg)
    monkeypatch.setitem(sys.modules, "delta.tables", delta_tables_mod)

    results = maint_worker.run_delta_maintenance(
        root_spark,
        delta_paths=(
            "/data/lakehouse/bronze/telemetry_raw",
            "/data/lakehouse/gold/gold_daily_summary",
        ),
        target_date="2026-12-18",
        run_optimize=True,
        run_vacuum=False,
    )

    assert results == {
        "/data/lakehouse/bronze/telemetry_raw": "OPTIMIZED",
        "/data/lakehouse/gold/gold_daily_summary": "OPTIMIZED",
    }
    assert recorded_ops == [
        ("/data/lakehouse/bronze/telemetry_raw", None, False),
        ("/data/lakehouse/gold/gold_daily_summary", "event_date = '2026-12-18'", False),
    ]


def test_run_maintenance_cycle_vacuum_every_n_and_operations_summary(monkeypatch: Any) -> None:
    root_spark = _FakeSparkSession()
    delta_calls: list[dict[str, Any]] = []

    monkeypatch.setattr(
        maint_worker,
        "refresh_gold_daily_summary",
        lambda *_a, **_kw: {"status": "MERGED", "rows": 4},
    )
    monkeypatch.setattr(
        maint_worker,
        "detect_sensor_conflicts",
        lambda *_a, **_kw: {"status": "MERGED", "conflicts": 2},
    )

    def _fake_delta_maint(
        _spark: Any,
        delta_paths: Any,
        *,
        run_optimize: bool = True,
        run_vacuum: bool = True,
        delete_before_date: str | None = None,
        **_kw: Any,
    ) -> dict[str, str]:
        delta_calls.append(
            {
                "run_optimize": run_optimize,
                "run_vacuum": run_vacuum,
                "delete_before_date": delete_before_date,
            }
        )
        status = "OPTIMIZED_AND_VACUUMED" if (run_optimize and run_vacuum) else "OPTIMIZED"
        return {p: status for p in delta_paths}

    monkeypatch.setattr(maint_worker, "run_delta_maintenance", _fake_delta_maint)

    c1 = maint_worker.run_maintenance_cycle(
        root_spark,
        lakehouse_root="/tmp/lh",
        vacuum_every_n=10,
        cycle_index=1,
    )
    c2 = maint_worker.run_maintenance_cycle(
        root_spark,
        lakehouse_root="/tmp/lh",
        vacuum_every_n=10,
        cycle_index=2,
    )
    c10 = maint_worker.run_maintenance_cycle(
        root_spark,
        lakehouse_root="/tmp/lh",
        vacuum_every_n=10,
        cycle_index=10,
        delete_before_date="2026-12-11",
    )

    assert delta_calls[0]["run_vacuum"] is True
    assert delta_calls[1]["run_vacuum"] is False
    assert delta_calls[2]["run_vacuum"] is True
    assert c1["operations"]["vacuum_ran"] is True
    assert c2["operations"]["vacuum_ran"] is False
    assert c2["operations"]["optimize_ran"] is True
    assert c10["operations"]["vacuum_ran"] is True
    assert c10["operations"]["delete_ran"] is True


def test_app_consume_maint_cmd_and_execute_time_travel_command(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    # Stub pyspark and delta modules so v4.src.streaming.app imports cleanly without JVM.
    pyspark_mod = ModuleType("pyspark")
    pyspark_sql = ModuleType("pyspark.sql")
    pyspark_sql.SparkSession = object  # type: ignore[attr-defined]
    pyspark_funcs = ModuleType("pyspark.sql.functions")
    pyspark_funcs.col = lambda name: name  # type: ignore[attr-defined]
    pyspark_funcs.current_timestamp = lambda: None  # type: ignore[attr-defined]
    pyspark_stream = ModuleType("pyspark.sql.streaming")
    pyspark_stream.StreamingQuery = object  # type: ignore[attr-defined]
    pyspark_types = ModuleType("pyspark.sql.types")
    for sym in (
        "BinaryType",
        "IntegerType",
        "LongType",
        "StringType",
        "StructField",
        "StructType",
        "TimestampType",
    ):
        setattr(pyspark_types, sym, object)

    monkeypatch.setitem(sys.modules, "pyspark", pyspark_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", pyspark_funcs)
    monkeypatch.setitem(sys.modules, "pyspark.sql.streaming", pyspark_stream)
    monkeypatch.setitem(sys.modules, "pyspark.sql.types", pyspark_types)
    sys.modules.pop("v4.src.streaming.app", None)
    app = importlib.import_module("v4.src.streaming.app")

    config = app.AppConfig(lakehouse_root=str(tmp_path))
    tmp_dir = tmp_path / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    cmd_file = tmp_dir / "maint_cmd.json"
    cmd_file.write_text(json.dumps({"action": "restore_gold_test"}), encoding="utf-8")

    consumed = app._consume_maint_cmd(config)
    assert consumed == {"action": "restore_gold_test"}
    assert not cmd_file.exists()
    assert app._consume_maint_cmd(config) is None

    # Test _execute_time_travel_command with fake Spark, DeltaTable, and streaming.maint_worker
    counts = iter([10, 0])
    versions = iter([4, 5])

    class _FakeHistDF:
        def __init__(self, v: int) -> None:
            self._v = v

        def select(self, _col: str) -> Self:
            return self

        def collect(self) -> list[dict[str, int]]:
            return [{"version": self._v}]

    class _FakeGoldTable:
        @staticmethod
        def isDeltaTable(_spark: Any, _path: str) -> bool:
            return True

        @classmethod
        def forPath(cls, _spark: Any, _path: str) -> _FakeGoldTable:
            return cls()

        def history(self, _n: int) -> _FakeHistDF:
            return _FakeHistDF(next(versions))

        def delete(self, cond: str) -> None:
            assert cond == "1 = 1"

    class _FakeChildConf(_FakeConf):
        def get(self, key: str) -> str:
            return self.values[key]

    class _FakeTTSpark(_FakeSparkSession):
        def __init__(self) -> None:
            super().__init__()
            self.conf = _FakeChildConf()
            self.conf.values["spark.sql.shuffle.partitions"] = "4"
            self.read = SimpleNamespace(
                format=lambda _fmt: SimpleNamespace(
                    load=lambda _p: _FakeDF(next(counts)),
                )
            )

        def newSession(self) -> _FakeTTSpark:
            child = _FakeTTSpark()
            self.child_sessions.append(child)
            return child

    fake_mw = ModuleType("streaming.maint_worker")
    fake_mw.restore_gold_table_to_version = lambda _s, path, version: {  # type: ignore[attr-defined]
        "table_path": path,
        "restored_version": version,
        "restored_rows": 10,
        "elapsed_seconds": 0.42,
    }
    delta_pkg = ModuleType("delta")
    delta_tables_mod = ModuleType("delta.tables")
    delta_tables_mod.DeltaTable = _FakeGoldTable  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "delta", delta_pkg)
    monkeypatch.setitem(sys.modules, "delta.tables", delta_tables_mod)
    monkeypatch.setitem(sys.modules, "streaming.maint_worker", fake_mw)

    root_spark = _FakeTTSpark()
    res = app._execute_time_travel_command(root_spark, config, {"action": "restore_gold_test"})

    child = root_spark.child_sessions[0]
    assert child.conf.values["spark.sql.shuffle.partitions"] == "32"
    assert (
        child.conf.values["spark.sql.sources.parallelPartitionDiscovery.parallelism"] == "8"
    )
    assert child.conf.values["spark.databricks.delta.vacuum.parallelDelete.enabled"] == "false"
    assert child.sparkContext.local_properties == [
        ("spark.scheduler.pool", "maint"),
        ("spark.scheduler.pool", None),
    ]
    assert res["status"] == "ok"
    assert res["maint_shuffle_partitions"] == "32"
    assert res["main_shuffle_partitions"] == "4"
    assert res["time_travel"] == {
        "gold_path": config.gold_summary_path,
        "v0": 4,
        "r0": 10,
        "v1": 5,
        "r1": 0,
        "restored": {
            "table_path": config.gold_summary_path,
            "restored_version": 4,
            "restored_rows": 10,
            "elapsed_seconds": 0.42,
        },
    }
