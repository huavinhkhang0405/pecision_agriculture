"""Unit tests for the maintenance worker's application hook."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from v4.src.streaming import maint_worker


def test_run_maint_cycle_uses_configured_bronze_silver_and_derived_dlq_paths(
    monkeypatch: Any,
) -> None:
    expected_paths = (
        "/data/lakehouse/bronze/telemetry_raw",
        "/data/lakehouse/silver/telemetry_clean",
        "/data/lakehouse/bronze/telemetry_dlq",
    )
    calls: list[tuple[Any, tuple[str, ...]]] = []

    def fake_run_delta_maintenance(
        spark: Any,
        delta_paths: tuple[str, ...],
    ) -> dict[str, str]:
        calls.append((spark, delta_paths))
        return {}

    monkeypatch.setattr(maint_worker, "run_delta_maintenance", fake_run_delta_maintenance)
    spark = object()
    config = SimpleNamespace(
        bronze_path=expected_paths[0],
        silver_path=expected_paths[1],
    )

    assert maint_worker.run_maint_cycle(spark, config) == {}
    assert calls == [(spark, expected_paths)]
