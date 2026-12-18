#!/usr/bin/env python3
"""PoC P1 Verification Script: Container health, OOMKilled, RAM/Disk caps, and maint newSession().

Run on the TV1 Host after starting the V4 Lean Edition Docker Compose stack:
    python3 v4/tests/poc/test_p1_ram_oom_maint.py
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import textwrap
import time
import urllib.request
from typing import Any

EXPECTED_CONTAINERS = [
    "v4-kafka",
    "v4-spark-master",
    "v4-spark-driver",
    "v4-spark-worker-1",
    "v4-spark-worker-2",
    "v4-postgres",
    "v4-grafana",
]

MAX_DISK_FOOTPRINT_BYTES = int(5.5 * 1024 * 1024 * 1024)  # 5.5 GiB ceiling
MAX_KAFKA_SEGMENT_BYTES = 33554432  # 32 MiB ceiling
V4_COMPOSE_IMAGES = frozenset(
    {
        "v4-spark:3.5.3",
        "apache/kafka:3.7.1",
        "postgres:16-alpine",
        "grafana/grafana-oss:11.3.0",
        "alpine:3.19",
    }
)
V4_VOLUME_PREFIX = "v4_"
MAINT_SIGNAL_SCRIPT = textwrap.dedent(
    """
    import os
    import pathlib
    import signal

    pids = []
    for p in pathlib.Path("/proc").iterdir():
        if not p.name.isdigit():
            continue
        pid = int(p.name)
        if pid == os.getpid():
            continue
        try:
            cmd = (p / "cmdline").read_bytes().replace(b"\\x00", b" ").decode("utf-8", errors="ignore")
        except OSError:
            continue
        if "python" in cmd and "streaming/app.py" in cmd:
            pids.append(pid)

    assert pids, "Python streaming/app.py PID not found"
    for pid in pids:
        os.kill(pid, signal.SIGUSR1)
    print(f"Signaled SIGUSR1 to Python driver PID(s): {pids}")
    """
).strip()


def _run_cmd(args: list[str]) -> str:
    proc = subprocess.run(args, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def _parse_size_to_bytes(raw: str) -> int:
    """Convert Docker human-readable size strings (e.g. '512MiB', '1.24GB', '32kB') to bytes."""
    text = raw.strip()
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)$", text)
    if not match:
        raise ValueError(f"Unrecognized size string: {raw!r}")
    value = float(match.group(1))
    unit = match.group(2).lower()
    multipliers = {
        "b": 1,
        "kb": 1000,
        "mb": 1000**2,
        "gb": 1000**3,
        "tb": 1000**4,
        "kib": 1024,
        "mib": 1024**2,
        "gib": 1024**3,
        "tib": 1024**4,
    }
    if unit not in multipliers:
        raise ValueError(f"Unknown size unit {unit!r} in {raw!r}")
    return int(value * multipliers[unit])


def check_containers_running_and_no_oom() -> list[dict[str, Any]]:
    """Verify every expected V4 container is running with OOMKilled == False."""
    raw = _run_cmd(["docker", "inspect", *EXPECTED_CONTAINERS])
    inspected = json.loads(raw)
    results: list[dict[str, Any]] = []
    for entry in inspected:
        name = entry["Name"].lstrip("/")
        state = entry["State"]
        status = state["Status"]
        oom_killed = bool(state["OOMKilled"])
        if status != "running":
            raise AssertionError(f"Container {name} status is {status!r}, expected 'running'")
        if oom_killed:
            raise AssertionError(f"Container {name} was OOMKilled!")
        results.append({"name": name, "status": status, "oom_killed": oom_killed})
    return results


def check_container_ram_limits() -> list[dict[str, Any]]:
    """Verify container memory usage via docker stats --no-stream stays within mem_limit."""
    raw = _run_cmd(["docker", "stats", "--no-stream", "--format", "{{json .}}", *EXPECTED_CONTAINERS])
    stats: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        mem_usage_raw, mem_limit_raw = [part.strip() for part in item["MemUsage"].split("/", 1)]
        usage_bytes = _parse_size_to_bytes(mem_usage_raw)
        limit_bytes = _parse_size_to_bytes(mem_limit_raw)
        if usage_bytes >= limit_bytes:
            raise AssertionError(
                f"{item['Name']} RAM usage {mem_usage_raw} >= limit {mem_limit_raw}"
            )
        stats.append(
            {
                "name": item["Name"],
                "mem_usage": mem_usage_raw,
                "mem_limit": mem_limit_raw,
                "mem_perc": item["MemPerc"],
            }
        )
    return stats


def check_disk_footprint_and_kafka_segments() -> dict[str, Any]:
    """Verify V4-only Docker footprint + Shared Volume < 5.5 GB and Kafka segments <= 32 MB."""
    df_raw = _run_cmd(["docker", "system", "df", "-v", "--format", "{{json .}}"])
    df_data = json.loads(df_raw)

    v4_images_bytes = 0
    seen_image_ids: set[str] = set()
    v4_images: list[dict[str, str]] = []
    for img in df_data.get("Images") or []:
        repo = str(img.get("Repository", ""))
        tag = str(img.get("Tag", ""))
        repo_tag = f"{repo}:{tag}"
        if repo_tag not in V4_COMPOSE_IMAGES:
            continue
        image_id = str(img.get("ID") or repo_tag)
        if image_id in seen_image_ids:
            continue
        seen_image_ids.add(image_id)
        size_str = str(img.get("Size", "0B"))
        v4_images_bytes += _parse_size_to_bytes(size_str)
        v4_images.append({"image": repo_tag, "id": image_id, "size": size_str})

    v4_volumes_bytes = 0
    v4_volumes: list[dict[str, str]] = []
    for vol in df_data.get("Volumes") or []:
        vol_name = str(vol.get("Name", ""))
        if not vol_name.startswith(V4_VOLUME_PREFIX):
            continue
        size_str = str(vol.get("Size", "0B"))
        v4_volumes_bytes += _parse_size_to_bytes(size_str)
        v4_volumes.append({"name": vol_name, "size": size_str})

    v4_total_bytes = v4_images_bytes + v4_volumes_bytes

    lakehouse_du = _run_cmd(["docker", "exec", "v4-spark-driver", "du", "-sb", "/data/lakehouse"])
    lakehouse_bytes = int(lakehouse_du.split()[0])

    # Check Kafka log segments inside v4-kafka
    seg_out = _run_cmd(
        [
            "docker",
            "exec",
            "v4-kafka",
            "sh",
            "-c",
            "find /var/lib/kafka/data -name '*.log' -exec stat -c '%s %n' {} + || true",
        ]
    )
    oversized_segments: list[str] = []
    for line in seg_out.splitlines():
        if not line.strip():
            continue
        seg_bytes_str, seg_path = line.split(None, 1)
        if int(seg_bytes_str) > MAX_KAFKA_SEGMENT_BYTES:
            oversized_segments.append(f"{seg_path} ({seg_bytes_str} bytes)")
    if oversized_segments:
        raise AssertionError(f"Kafka segments exceed 32 MB: {oversized_segments}")

    if lakehouse_bytes >= MAX_DISK_FOOTPRINT_BYTES:
        raise AssertionError(f"Shared volume /data/lakehouse ({lakehouse_bytes} B) >= 5.5 GiB")
    if v4_total_bytes >= MAX_DISK_FOOTPRINT_BYTES:
        raise AssertionError(
            f"V4 Docker disk footprint ({v4_total_bytes} B) >= 5.5 GiB: "
            f"images={v4_images}, volumes={v4_volumes}"
        )

    return {
        "v4_total_bytes": v4_total_bytes,
        "v4_images_bytes": v4_images_bytes,
        "v4_volumes_bytes": v4_volumes_bytes,
        "lakehouse_bytes": lakehouse_bytes,
        "v4_images": v4_images,
        "v4_volumes": v4_volumes,
    }


def _read_maint_status() -> dict[str, Any] | None:
    proc = subprocess.run(
        ["docker", "exec", "v4-spark-driver", "cat", "/data/lakehouse/tmp/maint_status.json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    return json.loads(proc.stdout)


def check_maint_new_session_and_active_streams(timeout_seconds: int = 120) -> dict[str, Any]:
    """Trigger a maint newSession() cycle via SIGUSR1 and verify Q1/Q2/Q3 remain active."""
    # 1. Confirm Spark Driver UI reports active streaming application
    with urllib.request.urlopen("http://127.0.0.1:4040/api/v1/applications", timeout=5) as resp:
        apps = json.loads(resp.read().decode("utf-8"))
    if not apps:
        raise AssertionError("No active Spark application found on Spark Driver UI (port 4040)")

    previous = _read_maint_status()
    prev_ts = previous.get("completed_at_utc") if previous else None

    # 2. Signal the live Python app.py driver process inside v4-spark-driver to run maint on newSession()
    _run_cmd(["docker", "exec", "v4-spark-driver", "python3", "-c", MAINT_SIGNAL_SCRIPT])

    deadline = time.monotonic() + timeout_seconds
    payload: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        current = _read_maint_status()
        if current and current.get("completed_at_utc") != prev_ts:
            payload = current
            break
        time.sleep(1.0)

    if payload is None:
        raise AssertionError(
            f"Timed out after {timeout_seconds}s waiting for maint_status.json update"
        )

    maint_res = payload.get("maint", {})
    if str(maint_res.get("maint_shuffle_partitions")) != "32":
        raise AssertionError(f"Expected maint shuffle.partitions=32, got {maint_res}")
    if str(maint_res.get("main_shuffle_partitions")) != "4":
        raise AssertionError(f"Main session shuffle.partitions mutated: {maint_res}")

    # 3. Verify Q1/Q2/Q3 streaming queries remain active
    active_queries = payload.get("active_queries", {})
    for expected_q in ("q1_fast_path", "q2_bronze_dlq", "q3_silver"):
        if not active_queries.get(expected_q, False):
            raise AssertionError(f"Streaming query {expected_q} is not active: {active_queries}")

    return payload


def test_containers_running_and_no_oom() -> None:
    """Pytest entrypoint: verify all 7 V4 containers are running with OOMKilled == False."""
    results = check_containers_running_and_no_oom()
    assert len(results) == len(EXPECTED_CONTAINERS)


def test_container_ram_limits() -> None:
    """Pytest entrypoint: verify every V4 container stays below its memory limit."""
    stats = check_container_ram_limits()
    assert len(stats) == len(EXPECTED_CONTAINERS)


def test_disk_footprint_and_kafka_segments() -> None:
    """Pytest entrypoint: verify V4 disk footprint < 5.5 GiB and Kafka segments <= 32 MiB."""
    disk_info = check_disk_footprint_and_kafka_segments()
    assert disk_info["v4_total_bytes"] < MAX_DISK_FOOTPRINT_BYTES


def test_maint_new_session_and_active_streams() -> None:
    """Pytest entrypoint: verify maint newSession() runs with 32 partitions without stopping Q1-Q3."""
    payload = check_maint_new_session_and_active_streams()
    active_queries = payload.get("active_queries", {})
    assert all(active_queries.get(q, False) for q in ("q1_fast_path", "q2_bronze_dlq", "q3_silver"))


def main() -> int:
    print("[1/4] Checking container status and OOMKilled == False...")
    containers = check_containers_running_and_no_oom()
    print(json.dumps(containers, indent=2))

    print("[2/4] Checking container RAM usage vs limits...")
    ram_stats = check_container_ram_limits()
    print(json.dumps(ram_stats, indent=2))

    print("[3/4] Checking disk footprint (< 5.5 GB) and Kafka 32 MB segments...")
    disk_info = check_disk_footprint_and_kafka_segments()
    print(json.dumps(disk_info, indent=2))

    print("[4/4] Verifying maint newSession() cycle and active streaming queries...")
    maint_info = check_maint_new_session_and_active_streams()
    print(json.dumps(maint_info, indent=2))

    print("POC P1 PASSED: 0 OOMKilled, RAM & Disk within limits, maint newSession() verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
