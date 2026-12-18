#!/usr/bin/env python3
"""Shared host-side utilities for Sprint 2 PoC verification suites (P2, P3, P4).

All top-level imports are Python standard library only so pytest collection and
CI checks succeed without optional client libraries (`psycopg2`, `confluent_kafka`).
Runtime database and Kafka calls lazily use client drivers when installed and
fall back to `docker exec` against the running V4 Lean Edition containers.
"""

from __future__ import annotations

import base64
import json
import math
import os
import re
import shutil
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Self

EXPECTED_CONTAINERS: tuple[str, ...] = (
    "v4-kafka",
    "v4-spark-master",
    "v4-spark-driver",
    "v4-spark-worker-1",
    "v4-spark-worker-2",
    "v4-postgres",
    "v4-grafana",
)

SPARK_WORKER_CONTAINERS: tuple[str, ...] = (
    "v4-spark-worker-1",
    "v4-spark-worker-2",
)

DEFAULT_KAFKA_CONTAINER = os.getenv("V4_KAFKA_CONTAINER", "v4-kafka")
DEFAULT_KAFKA_INTERNAL_BOOTSTRAP = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "kafka:9092")
DEFAULT_KAFKA_EXTERNAL_BOOTSTRAP = os.getenv(
    "KAFKA_EXTERNAL_BOOTSTRAP",
    f"localhost:{os.getenv('KAFKA_EXTERNAL_PORT', '29092')}",
)
DEFAULT_TELEMETRY_TOPIC = os.getenv("KAFKA_TELEMETRY_TOPIC", "sensor_data")
DEFAULT_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "sensor_dlq")

DEFAULT_POSTGRES_CONTAINER = os.getenv("V4_POSTGRES_CONTAINER", "v4-postgres")
DEFAULT_POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
DEFAULT_POSTGRES_PORT = int(os.getenv("POSTGRES_HOST_PORT", os.getenv("POSTGRES_PORT", "5433")))
DEFAULT_POSTGRES_DB = os.getenv("POSTGRES_DB", "v4_agri")
DEFAULT_POSTGRES_USER = os.getenv("POSTGRES_USER", "agri_user")
DEFAULT_POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "agri_pass")

DEFAULT_SPARK_DRIVER_CONTAINER = os.getenv("V4_SPARK_DRIVER_CONTAINER", "v4-spark-driver")
DEFAULT_SPARK_UI_URL = os.getenv("V4_SPARK_UI_URL", "http://127.0.0.1:4040")
DEFAULT_CHECKPOINTS_ROOT = os.getenv("LAKEHOUSE_CHECKPOINTS_ROOT", "/data/lakehouse/checkpoints")

EVIDENCE_DIR = Path(__file__).resolve().parents[2] / "data" / "poc_evidence" / "s2"
EVIDENCE_DIR_S3 = Path(__file__).resolve().parents[2] / "data" / "poc_evidence" / "s3"

DEFAULT_GRAFANA_URL = os.getenv("V4_GRAFANA_URL", "http://127.0.0.1:3000")
DEFAULT_GRAFANA_USER = os.getenv("GRAFANA_ADMIN_USER", "admin")
DEFAULT_GRAFANA_PASSWORD = os.getenv("GRAFANA_ADMIN_PASSWORD", "admin")
DEFAULT_FORECASTS_ROOT = os.getenv("LAKEHOUSE_FORECASTS_ROOT", "/data/lakehouse/forecasts")
VN_TZ = timezone(timedelta(hours=7))


def utc_now_iso() -> str:
    """Return the current UTC timestamp formatted as ISO-8601."""
    return datetime.now(UTC).isoformat()


def run_cmd(
    args: Sequence[str],
    *,
    input_text: str | None = None,
    check: bool = True,
    timeout: float | None = None,
) -> str:
    """Execute a subprocess command and return stripped stdout."""
    proc = subprocess.run(
        list(args),
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(args)}\n"
            f"stdout: {proc.stdout.strip()}\n"
            f"stderr: {proc.stderr.strip()}"
        )
    return proc.stdout.strip()


def parse_size_to_bytes(raw: str) -> int:
    """Convert Docker human-readable size strings (e.g. '512MiB', '1.24GB') to bytes."""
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


def check_host_disk_free_gb(
    path: str = "/mnt/c",
    min_free_gb: float = 10.0,
    strict: bool = False,
) -> dict[str, Any]:
    """Verify host free disk space (falling back to '/' when '/mnt/c' is absent)."""
    target = Path(path)
    if not target.exists():
        target = Path("/")
    usage = shutil.disk_usage(target)
    free_gb = round(usage.free / (1024**3), 3)
    total_gb = round(usage.total / (1024**3), 3)
    passed = free_gb > min_free_gb
    if strict and not passed:
        raise AssertionError(
            f"Host free disk space on {target} is {free_gb:.2f} GiB <= {min_free_gb:.2f} GiB"
        )
    return {
        "checked_path": str(target),
        "free_gb": free_gb,
        "total_gb": total_gb,
        "min_free_gb": min_free_gb,
        "passed": passed,
    }


def inspect_containers_oom(
    containers: Sequence[str] = EXPECTED_CONTAINERS,
) -> list[dict[str, Any]]:
    """Inspect Docker containers and report status and OOMKilled flags."""
    raw = run_cmd(["docker", "inspect", *containers])
    inspected = json.loads(raw)
    results: list[dict[str, Any]] = []
    for entry in inspected:
        name = entry["Name"].lstrip("/")
        state = entry["State"]
        results.append(
            {
                "name": name,
                "status": str(state.get("Status", "")),
                "running": bool(state.get("Running", False)),
                "oom_killed": bool(state.get("OOMKilled", False)),
                "exit_code": int(state.get("ExitCode", 0)),
                "restart_count": int(entry.get("RestartCount", 0)),
            }
        )
    return results


def assert_no_oom_killed(
    containers: Sequence[str] = EXPECTED_CONTAINERS,
    require_running: bool = True,
) -> list[dict[str, Any]]:
    """Assert every specified container has OOMKilled == False (and optionally is running)."""
    results = inspect_containers_oom(containers)
    for item in results:
        if item["oom_killed"]:
            raise AssertionError(f"Container {item['name']} was OOMKilled!")
        if require_running and item["status"] != "running":
            raise AssertionError(
                f"Container {item['name']} status is {item['status']!r}, expected 'running'"
            )
    return results


def sample_docker_stats(
    containers: Sequence[str] = EXPECTED_CONTAINERS,
) -> list[dict[str, Any]]:
    """Capture a single `docker stats --no-stream` snapshot for target containers."""
    raw = run_cmd(["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers])
    ts = utc_now_iso()
    samples: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        mem_usage_raw, mem_limit_raw = [part.strip() for part in item["MemUsage"].split("/", 1)]
        usage_bytes = parse_size_to_bytes(mem_usage_raw)
        limit_bytes = parse_size_to_bytes(mem_limit_raw)
        mem_pct = round((usage_bytes / limit_bytes) * 100.0, 2) if limit_bytes > 0 else 0.0
        samples.append(
            {
                "timestamp_utc": ts,
                "name": str(item["Name"]),
                "mem_usage_raw": mem_usage_raw,
                "mem_limit_raw": mem_limit_raw,
                "mem_usage_bytes": usage_bytes,
                "mem_limit_bytes": limit_bytes,
                "mem_pct": mem_pct,
                "cpu_pct": str(item.get("CPUPerc", "0.00%")),
            }
        )
    return samples


def update_peak_ram(
    peaks: dict[str, dict[str, Any]],
    stats: Sequence[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Update per-container peak memory metrics in place and return the map."""
    for sample in stats:
        name = sample["name"]
        existing = peaks.get(name)
        if existing is None or sample["mem_usage_bytes"] > existing["peak_usage_bytes"]:
            peaks[name] = {
                "name": name,
                "peak_usage_bytes": sample["mem_usage_bytes"],
                "mem_limit_bytes": sample["mem_limit_bytes"],
                "peak_usage_raw": sample["mem_usage_raw"],
                "mem_limit_raw": sample["mem_limit_raw"],
                "peak_pct": sample["mem_pct"],
                "observed_at_utc": sample["timestamp_utc"],
            }
    return peaks


def check_spark_driver_active(spark_ui_url: str = DEFAULT_SPARK_UI_URL) -> dict[str, Any]:
    """Verify the Spark Driver UI reports an active streaming application."""
    url = f"{spark_ui_url.rstrip('/')}/api/v1/applications"
    with urllib.request.urlopen(url, timeout=5) as resp:
        apps = json.loads(resp.read().decode("utf-8"))
    if not apps:
        raise AssertionError(f"No active Spark application found at {url}")
    return {"active_apps": len(apps), "app": apps[0]}


def wait_for_streaming_queries_ready(
    queries: Sequence[str] = ("q1_fast", "q2_bronze", "q3_silver"),
    *,
    require_commits: bool = True,
    timeout_sec: float = 120.0,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    checkpoints_root: str = DEFAULT_CHECKPOINTS_ROOT,
) -> dict[str, bool]:
    """Wait until Spark UI is active and all query checkpoints have completed their initial batch."""
    deadline = time.monotonic() + timeout_sec
    root = checkpoints_root.rstrip("/")
    query_list = list(queries)
    status: dict[str, bool] = {q: False for q in query_list}

    while time.monotonic() < deadline:
        try:
            check_spark_driver_active()
            probe_cmd = (
                "for q in "
                + " ".join(query_list)
                + "; do "
                + (
                    f'if [ -f "{root}/$q/metadata" ] && [ -d "{root}/$q/commits" ] '
                    f'&& find "{root}/$q/commits" -maxdepth 1 -type f ! -name ".*" | grep -q .; then '
                    if require_commits
                    else f'if [ -f "{root}/$q/metadata" ]; then '
                )
                + 'echo "$q:1"; else echo "$q:0"; fi; done'
            )
            out = run_cmd(["docker", "exec", driver_container, "sh", "-c", probe_cmd], check=False)
            for line in out.splitlines():
                if ":" in line:
                    qname, flag = line.strip().split(":", 1)
                    if qname in status:
                        status[qname] = flag == "1"
            if all(status.values()):
                return status
        except (OSError, RuntimeError, ValueError, urllib.error.URLError, json.JSONDecodeError):
            time.sleep(2.0)
            continue
        time.sleep(2.0)

    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for streaming queries {query_list} ready: {status}"
    )


def get_topic_offsets(
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    time_spec: str = "-1",
    kafka_container: str = DEFAULT_KAFKA_CONTAINER,
    bootstrap_server: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
) -> dict[int, int]:
    """Query per-partition Kafka offsets (`-1` = latest end, `-2` = earliest)."""
    out = run_cmd(
        [
            "docker",
            "exec",
            kafka_container,
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            bootstrap_server,
            "--topic",
            topic,
            "--time",
            time_spec,
        ]
    )
    offsets: dict[int, int] = {}
    for line in out.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            offsets[int(parts[1])] = int(parts[2])
    return offsets


def get_topic_message_count(
    topic: str = DEFAULT_DLQ_TOPIC,
    kafka_container: str = DEFAULT_KAFKA_CONTAINER,
    bootstrap_server: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
) -> int:
    """Return total messages currently retained in a Kafka topic (end - earliest)."""
    earliest = get_topic_offsets(
        topic=topic,
        time_spec="-2",
        kafka_container=kafka_container,
        bootstrap_server=bootstrap_server,
    )
    latest = get_topic_offsets(
        topic=topic,
        time_spec="-1",
        kafka_container=kafka_container,
        bootstrap_server=bootstrap_server,
    )
    return sum(max(0, latest.get(p, 0) - earliest.get(p, 0)) for p in latest)


def read_topic_messages(
    topic: str = DEFAULT_DLQ_TOPIC,
    max_messages: int = 200,
    timeout_ms: int = 5000,
    kafka_container: str = DEFAULT_KAFKA_CONTAINER,
    bootstrap_server: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
) -> list[str]:
    """Read messages from a Kafka topic from beginning with bounded timeout."""
    proc = subprocess.run(
        [
            "docker",
            "exec",
            kafka_container,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            bootstrap_server,
            "--topic",
            topic,
            "--from-beginning",
            "--timeout-ms",
            str(timeout_ms),
            "--max-messages",
            str(max_messages),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    # kafka-console-consumer exits non-zero when timeout-ms elapses before max-messages.
    if proc.returncode != 0 and "Processed a total of" not in proc.stderr and not proc.stdout.strip():
        raise RuntimeError(
            f"Failed reading Kafka topic {topic!r} (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    return [line for line in proc.stdout.splitlines() if line.strip()]


def get_spark_checkpoint_offsets(
    checkpoint_subdir: str = "q1_fast",
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    checkpoints_root: str = DEFAULT_CHECKPOINTS_ROOT,
) -> dict[int, int]:
    """Read latest committed Kafka offsets from a Spark Structured Streaming checkpoint."""
    offsets_dir = f"{checkpoints_root.rstrip('/')}/{checkpoint_subdir}/offsets"
    script = (
        "import os, json, sys\n"
        f"d = {offsets_dir!r}\n"
        "if not os.path.isdir(d):\n"
        "    print('{}'); sys.exit(0)\n"
        "batches = [int(x) for x in os.listdir(d) if x.isdigit()]\n"
        "if not batches:\n"
        "    print('{}'); sys.exit(0)\n"
        "latest = os.path.join(d, str(max(batches)))\n"
        "with open(latest, 'r', encoding='utf-8') as f:\n"
        "    lines = [ln.strip() for ln in f if ln.strip()]\n"
        "for ln in reversed(lines):\n"
        "    if ln.startswith('{'):\n"
        "        data = json.loads(ln)\n"
        f"        if {topic!r} in data:\n"
        f"            print(json.dumps(data[{topic!r}])); sys.exit(0)\n"
        "print('{}')\n"
    )
    raw = run_cmd(["docker", "exec", driver_container, "python3", "-c", script])
    parsed = json.loads(raw or "{}")
    return {int(k): int(v) for k, v in parsed.items()}


def get_kafka_consumer_lag(
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    group_id: str | None = None,
    checkpoint_subdir: str = "q1_fast",
    kafka_container: str = DEFAULT_KAFKA_CONTAINER,
    bootstrap_server: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
) -> dict[str, Any]:
    """Compute per-partition and total consumer lag via group offsets or Spark checkpoints."""
    end_offsets = get_topic_offsets(
        topic=topic,
        time_spec="-1",
        kafka_container=kafka_container,
        bootstrap_server=bootstrap_server,
    )

    if group_id:
        out = run_cmd(
            [
                "docker",
                "exec",
                kafka_container,
                "/opt/kafka/bin/kafka-consumer-groups.sh",
                "--bootstrap-server",
                bootstrap_server,
                "--describe",
                "--group",
                group_id,
            ],
            check=False,
        )
        committed: dict[int, int] = {}
        per_partition: dict[int, int] = {}
        for line in out.splitlines():
            cols = line.split()
            if len(cols) >= 6 and cols[1] == topic and cols[2].isdigit():
                part = int(cols[2])
                curr = int(cols[3]) if cols[3].isdigit() else 0
                end = int(cols[4]) if cols[4].isdigit() else end_offsets.get(part, 0)
                lag = int(cols[5]) if cols[5].isdigit() else max(0, end - curr)
                committed[part] = curr
                per_partition[part] = max(0, lag)
        if per_partition:
            return {
                "timestamp_utc": utc_now_iso(),
                "topic": topic,
                "source": f"kafka_group:{group_id}",
                "end_offsets": end_offsets,
                "committed_offsets": committed,
                "per_partition_lag": per_partition,
                "total_lag": sum(per_partition.values()),
            }

    ckpt_offsets = get_spark_checkpoint_offsets(
        checkpoint_subdir=checkpoint_subdir,
        topic=topic,
        driver_container=driver_container,
    )
    per_partition = {
        part: max(0, end_val - ckpt_offsets.get(part, 0))
        for part, end_val in end_offsets.items()
    }
    return {
        "timestamp_utc": utc_now_iso(),
        "topic": topic,
        "source": f"spark_checkpoint:{checkpoint_subdir}",
        "end_offsets": end_offsets,
        "committed_offsets": ckpt_offsets,
        "per_partition_lag": per_partition,
        "total_lag": sum(per_partition.values()),
    }


def produce_kafka_messages(
    messages: Sequence[tuple[str | None, str]],
    topic: str = DEFAULT_TELEMETRY_TOPIC,
    bootstrap_external: str = DEFAULT_KAFKA_EXTERNAL_BOOTSTRAP,
    kafka_container: str = DEFAULT_KAFKA_CONTAINER,
    bootstrap_internal: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
    chunk_size: int = 5000,
) -> int:
    """Produce `(key, value)` messages to Kafka using confluent_kafka or console-producer."""
    if not messages:
        return 0

    try:
        from confluent_kafka import Producer  # type: ignore[import-not-found]

        producer = Producer({"bootstrap.servers": bootstrap_external, "linger.ms": 5})
        for idx, (key, val) in enumerate(messages):
            key_bytes = key.encode("utf-8") if key is not None else None
            while True:
                try:
                    producer.produce(topic=topic, key=key_bytes, value=val.encode("utf-8"))
                    break
                except BufferError:
                    producer.poll(0.05)
            if (idx + 1) % 500 == 0:
                producer.poll(0)
        remaining = producer.flush(timeout=30.0)
        if remaining != 0:
            raise RuntimeError(f"Kafka producer flush left {remaining} unsent messages")
        return len(messages)
    except ImportError:
        pass

    sent = 0
    for start in range(0, len(messages), chunk_size):
        chunk = messages[start : start + chunk_size]
        lines = []
        for key, val in chunk:
            safe_key = "" if key is None else str(key).replace("\t", " ")
            safe_val = val.replace("\n", " ")
            lines.append(f"{safe_key}\t{safe_val}")
        payload_text = "\n".join(lines) + "\n"
        run_cmd(
            [
                "docker",
                "exec",
                "-i",
                kafka_container,
                "/opt/kafka/bin/kafka-console-producer.sh",
                "--bootstrap-server",
                bootstrap_internal,
                "--topic",
                topic,
                "--property",
                "parse.key=true",
                "--property",
                "key.separator=\t",
            ],
            input_text=payload_text,
        )
        sent += len(chunk)
    return sent


_PERSISTENT_PRODUCER_WORKER_SCRIPT = """
import json
import sys
from confluent_kafka import Producer

bootstrap = sys.argv[1]
producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
sys.stdout.write("READY\\n")
sys.stdout.flush()

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    req = json.loads(line)
    topic = req["topic"]
    msgs = req["messages"]
    for idx, pair in enumerate(msgs):
        key, val = pair
        key_bytes = str(key).encode("utf-8") if key is not None else None
        val_bytes = str(val).encode("utf-8")
        while True:
            try:
                producer.produce(topic=topic, key=key_bytes, value=val_bytes)
                break
            except BufferError:
                producer.poll(0.05)
        if (idx + 1) % 500 == 0:
            producer.poll(0)
    remaining = producer.flush(timeout=30.0)
    if remaining != 0:
        sys.stdout.write(f"ERR:{remaining}\\n")
    else:
        sys.stdout.write(f"OK:{len(msgs)}\\n")
    sys.stdout.flush()
""".strip()


class PersistentKafkaProducer:
    """Persistent Kafka producer avoiding per-tick JVM respawn overhead.

    Uses host-side `confluent_kafka.Producer` when installed; otherwise keeps a
    single persistent `/opt/venv/bin/python3` worker open inside `v4-spark-driver`
    communicating over stdin/stdout JSON lines.
    """

    def __init__(
        self,
        topic: str = DEFAULT_TELEMETRY_TOPIC,
        bootstrap_external: str = DEFAULT_KAFKA_EXTERNAL_BOOTSTRAP,
        driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
        bootstrap_internal: str = DEFAULT_KAFKA_INTERNAL_BOOTSTRAP,
    ) -> None:
        self.topic = topic
        self.bootstrap_external = bootstrap_external
        self.driver_container = driver_container
        self.bootstrap_internal = bootstrap_internal
        self._local_producer: Any = None
        self._proc: subprocess.Popen[str] | None = None

    def __enter__(self) -> Self:
        try:
            from confluent_kafka import Producer  # type: ignore[import-not-found]

            self._local_producer = Producer(
                {"bootstrap.servers": self.bootstrap_external, "linger.ms": 5}
            )
            return self
        except ImportError:
            pass

        self._proc = subprocess.Popen(
            [
                "docker",
                "exec",
                "-i",
                self.driver_container,
                "/opt/venv/bin/python3",
                "-u",
                "-c",
                _PERSISTENT_PRODUCER_WORKER_SCRIPT,
                self.bootstrap_internal,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        assert self._proc.stdout is not None
        ready_line = self._proc.stdout.readline().strip()
        if ready_line != "READY":
            stderr_out = self._proc.stderr.read() if self._proc.stderr is not None else ""
            self.__exit__(None, None, None)
            raise RuntimeError(
                f"PersistentKafkaProducer worker failed to initialize: "
                f"stdout={ready_line!r}, stderr={stderr_out.strip()}"
            )
        return self

    def send_batch(
        self,
        messages: Sequence[tuple[str | None, str]],
        topic: str | None = None,
    ) -> int:
        """Send a batch of `(key, value)` messages and flush to broker."""
        if not messages:
            return 0
        target_topic = topic or self.topic

        if self._local_producer is not None:
            for idx, (key, val) in enumerate(messages):
                key_bytes = key.encode("utf-8") if key is not None else None
                while True:
                    try:
                        self._local_producer.produce(
                            topic=target_topic,
                            key=key_bytes,
                            value=val.encode("utf-8"),
                        )
                        break
                    except BufferError:
                        self._local_producer.poll(0.05)
                if (idx + 1) % 500 == 0:
                    self._local_producer.poll(0)
            remaining = self._local_producer.flush(timeout=30.0)
            if remaining != 0:
                raise RuntimeError(f"Kafka producer flush left {remaining} unsent messages")
            return len(messages)

        if self._proc is None or self._proc.stdin is None or self._proc.stdout is None:
            raise RuntimeError("PersistentKafkaProducer is not active")

        payload = json.dumps(
            {
                "topic": target_topic,
                "messages": [[k, v] for k, v in messages],
            },
            separators=(",", ":"),
        )
        self._proc.stdin.write(payload + "\n")
        self._proc.stdin.flush()
        ack = self._proc.stdout.readline().strip()
        if not ack.startswith("OK:"):
            stderr_out = ""
            if self._proc.poll() is not None and self._proc.stderr is not None:
                stderr_out = self._proc.stderr.read().strip()
            raise RuntimeError(
                f"PersistentKafkaProducer batch failed: ack={ack!r}, stderr={stderr_out!r}"
            )
        return int(ack.split(":", 1)[1])

    def __exit__(self, *_args: object) -> None:
        proc = self._proc
        self._proc = None
        if proc is None:
            return
        try:
            if proc.stdin is not None and not proc.stdin.closed:
                proc.stdin.close()
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                proc.kill()
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None and not stream.closed:
                    stream.close()


def pg_query_rows(
    sql: str,
    *,
    host: str = DEFAULT_POSTGRES_HOST,
    port: int = DEFAULT_POSTGRES_PORT,
    dbname: str = DEFAULT_POSTGRES_DB,
    user: str = DEFAULT_POSTGRES_USER,
    password: str = DEFAULT_POSTGRES_PASSWORD,
    pg_container: str = DEFAULT_POSTGRES_CONTAINER,
) -> list[dict[str, Any]]:
    """Execute a SELECT query against V4 PostgreSQL and return JSON-serializable rows."""
    cleaned_sql = sql.strip().rstrip(";")

    for driver_name in ("psycopg2", "psycopg"):
        try:
            driver = __import__(driver_name)
            conn = driver.connect(
                host=host,
                port=port,
                dbname=dbname,
                user=user,
                password=password,
                connect_timeout=5,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(cleaned_sql)
                    cols = [desc[0] for desc in (cur.description or [])]
                    rows: list[dict[str, Any]] = []
                    for rec in cur.fetchall():
                        row_dict: dict[str, Any] = {}
                        for col_name, val in zip(cols, rec, strict=True):
                            if isinstance(val, datetime):
                                row_dict[col_name] = val.astimezone(UTC).isoformat()
                            elif isinstance(val, uuid.UUID):
                                row_dict[col_name] = str(val)
                            else:
                                row_dict[col_name] = val
                        rows.append(row_dict)
                    return rows
            finally:
                conn.close()
        except ImportError:
            continue

    wrapped_sql = f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({cleaned_sql}) t;"
    out = run_cmd(
        [
            "docker",
            "exec",
            "-i",
            pg_container,
            "env",
            f"PGPASSWORD={password}",
            "psql",
            "-U",
            user,
            "-d",
            dbname,
            "-t",
            "-A",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            wrapped_sql,
        ]
    )
    return json.loads(out or "[]")


def pg_query_scalar(
    sql: str,
    *,
    host: str = DEFAULT_POSTGRES_HOST,
    port: int = DEFAULT_POSTGRES_PORT,
    dbname: str = DEFAULT_POSTGRES_DB,
    user: str = DEFAULT_POSTGRES_USER,
    password: str = DEFAULT_POSTGRES_PASSWORD,
    pg_container: str = DEFAULT_POSTGRES_CONTAINER,
) -> str | None:
    """Execute a scalar SQL query and return the first column of the first row as text."""
    rows = pg_query_rows(
        sql,
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        pg_container=pg_container,
    )
    if not rows:
        return None
    first_val = next(iter(rows[0].values()), None)
    return None if first_val is None else str(first_val)


def compute_percentiles(values: Sequence[float]) -> dict[str, float]:
    """Compute count, min, p50, p95, p99, max, and mean using linear interpolation."""
    if not values:
        raise ValueError("Cannot compute percentiles on an empty sequence")
    ordered = sorted(float(v) for v in values)

    def _pct(q: float) -> float:
        if len(ordered) == 1:
            return ordered[0]
        pos = (len(ordered) - 1) * q
        lo = math.floor(pos)
        hi = math.ceil(pos)
        if lo == hi:
            return ordered[lo]
        return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)

    return {
        "count": len(ordered),
        "min": round(ordered[0], 3),
        "p50": round(_pct(0.50), 3),
        "p95": round(_pct(0.95), 3),
        "p99": round(_pct(0.99), 3),
        "max": round(ordered[-1], 3),
        "mean": round(sum(ordered) / len(ordered), 3),
    }


def build_telemetry_payload(
    station_id: str,
    cell_id: str,
    raw_event_time: datetime | str,
    ec_w: float,
    vwc: float,
    *,
    rain_flag: bool = False,
    event_uuid: str | None = None,
    sequence: int | None = None,
    run_id: str | None = None,
    source: str | None = None,
) -> dict[str, Any]:
    """Construct a strict `telemetry.v4.json` compliant payload dictionary."""
    if isinstance(raw_event_time, datetime):
        ts_str = raw_event_time.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        ts_str = str(raw_event_time)

    payload: dict[str, Any] = {
        "schema_version": "telemetry.v4",
        "event_uuid": event_uuid or str(uuid.uuid4()),
        "station_id": station_id,
        "cell_id": cell_id,
        "raw_event_time": ts_str,
        "EC_w": float(ec_w),
        "VWC": float(vwc),
        "rain_flag": bool(rain_flag),
    }
    if sequence is not None:
        payload["sequence"] = int(sequence)
    if run_id is not None:
        payload["run_id"] = str(run_id)
    if source is not None:
        payload["source"] = str(source)
    return payload


def write_evidence_report(
    poc_id: str,
    payload: dict[str, Any],
    evidence_dir: Path = EVIDENCE_DIR,
) -> Path:
    """Write a structured PoC JSON metrics report to `v4/data/poc_evidence/s2/`."""
    evidence_dir.mkdir(parents=True, exist_ok=True)
    out_path = evidence_dir / f"{poc_id}_metrics.json"
    enriched = {
        "poc_id": poc_id,
        "generated_at_utc": utc_now_iso(),
        **payload,
    }
    out_path.write_text(json.dumps(enriched, indent=2), encoding="utf-8")
    return out_path


def _classify_moisture_bucket(theta_hat: float, mad: float = 0.28, fc: float = 0.38) -> str:
    if theta_hat < mad:
        return "DEFICIT"
    if theta_hat < fc:
        return "SUFFICIENT"
    return "SURPLUS"


def build_deterministic_forecast_payload(
    date_utc7: str,
    *,
    cell_overrides: dict[str, float] | None = None,
    default_theta: float = 0.34,
    n_cells: int = 42,
    mad: float = 0.28,
    fc: float = 0.38,
    model_name: str = "synthetic_replay",
) -> dict[str, Any]:
    """Build a schema-compliant UTC+7 forecast payload using stdlib only."""
    overrides = cell_overrides or {}
    cells: dict[str, dict[str, Any]] = {}
    for idx in range(n_cells):
        cell_id = f"CELL_{idx:03d}"
        theta = float(overrides.get(cell_id, default_theta))
        theta = max(0.0, min(1.0, round(theta, 4)))
        cells[cell_id] = {
            "theta_hat": theta,
            "quantile_level": 0.5,
            "moisture_class": _classify_moisture_bucket(theta, mad=mad, fc=fc),
        }
    return {
        "forecast_version": "v4.0-synthetic-utc7",
        "model_name": model_name,
        "date_utc7": date_utc7,
        "forecast_date_utc7": date_utc7,
        "generated_at_utc7": datetime.now(VN_TZ).isoformat(timespec="seconds"),
        "region": "An Giang - Dong Thap",
        "thresholds": {"mad": float(mad), "fc": float(fc)},
        "cells": cells,
    }


def atomic_write_forecast_in_driver(
    date_utc7: str,
    payload: dict[str, Any],
    *,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    forecasts_root: str = DEFAULT_FORECASTS_ROOT,
) -> str:
    """Atomically write `date=YYYY-MM-DD.json` inside `v4-spark-driver` via fsync+replace."""
    root = forecasts_root.rstrip("/")
    script = (
        "import json, os, sys\n"
        f"out_dir = {root!r}\n"
        f"date_utc7 = {date_utc7!r}\n"
        "payload = json.loads(sys.stdin.read())\n"
        "os.makedirs(out_dir, exist_ok=True)\n"
        "target = os.path.join(out_dir, f'date={date_utc7}.json')\n"
        "tmp = os.path.join(out_dir, f'date={date_utc7}.json.tmp.{os.getpid()}')\n"
        "with open(tmp, 'w', encoding='utf-8', newline='\\n') as f:\n"
        "    json.dump(payload, f, indent=2)\n"
        "    f.write('\\n')\n"
        "    f.flush()\n"
        "    os.fsync(f.fileno())\n"
        "os.replace(tmp, target)\n"
        "print(target)\n"
    )
    return run_cmd(
        ["docker", "exec", "-i", driver_container, "python3", "-c", script],
        input_text=json.dumps(payload),
    )


def remove_forecast_in_driver(
    date_utc7: str,
    *,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    forecasts_root: str = DEFAULT_FORECASTS_ROOT,
) -> None:
    """Remove `date=YYYY-MM-DD.json` inside `v4-spark-driver` if present."""
    target = f"{forecasts_root.rstrip('/')}/date={date_utc7}.json"
    run_cmd(["docker", "exec", driver_container, "rm", "-f", target])


def read_maint_status_in_driver(
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    status_path: str = "/data/lakehouse/tmp/maint_status.json",
) -> dict[str, Any] | None:
    """Read `/data/lakehouse/tmp/maint_status.json` from `v4-spark-driver` if present."""
    proc = subprocess.run(
        ["docker", "exec", driver_container, "cat", status_path],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    return json.loads(proc.stdout)


def trigger_maint_cycle_sigusr1(
    *,
    timeout_sec: float = 120.0,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    status_path: str = "/data/lakehouse/tmp/maint_status.json",
) -> dict[str, Any]:
    """Signal live `streaming/app.py` via SIGUSR1 and wait for `maint_status.json` advance."""
    previous = read_maint_status_in_driver(
        driver_container=driver_container,
        status_path=status_path,
    )
    prev_ts = previous.get("completed_at_utc") if previous else None

    signal_script = (
        "import os, pathlib, signal\n"
        "pids = []\n"
        "for p in pathlib.Path('/proc').iterdir():\n"
        "    if not p.name.isdigit():\n"
        "        continue\n"
        "    pid = int(p.name)\n"
        "    if pid == os.getpid():\n"
        "        continue\n"
        "    try:\n"
        "        cmd = (p / 'cmdline').read_bytes().replace(b'\\x00', b' ').decode('utf-8', errors='ignore')\n"
        "    except OSError:\n"
        "        continue\n"
        "    if 'python' in cmd and 'streaming/app.py' in cmd:\n"
        "        pids.append(pid)\n"
        "assert pids, 'Python streaming/app.py PID not found'\n"
        "for pid in pids:\n"
        "    os.kill(pid, signal.SIGUSR1)\n"
    )
    run_cmd(["docker", "exec", driver_container, "python3", "-c", signal_script])

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        current = read_maint_status_in_driver(
            driver_container=driver_container,
            status_path=status_path,
        )
        if current and current.get("completed_at_utc") != prev_ts:
            return current
        time.sleep(1.0)

    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for {status_path} update after SIGUSR1"
    )


def trigger_maint_command_sigusr1(
    command: dict[str, Any],
    *,
    timeout_sec: float = 120.0,
    driver_container: str = DEFAULT_SPARK_DRIVER_CONTAINER,
    cmd_path: str = "/data/lakehouse/tmp/maint_cmd.json",
    status_path: str = "/data/lakehouse/tmp/maint_status.json",
) -> dict[str, Any]:
    """Atomically write a maintenance command JSON inside `v4-spark-driver` and trigger SIGUSR1."""
    write_script = (
        "import json, os, sys\n"
        f"target = {cmd_path!r}\n"
        "payload = json.loads(sys.stdin.read())\n"
        "os.makedirs(os.path.dirname(target), exist_ok=True)\n"
        "tmp = f'{target}.tmp.{os.getpid()}'\n"
        "with open(tmp, 'w', encoding='utf-8') as f:\n"
        "    json.dump(payload, f)\n"
        "    f.flush()\n"
        "    os.fsync(f.fileno())\n"
        "os.replace(tmp, target)\n"
    )
    run_cmd(
        ["docker", "exec", "-i", driver_container, "python3", "-c", write_script],
        input_text=json.dumps(command),
    )
    return trigger_maint_cycle_sigusr1(
        timeout_sec=timeout_sec,
        driver_container=driver_container,
        status_path=status_path,
    )


def grafana_api_get(
    path: str,
    *,
    base_url: str = DEFAULT_GRAFANA_URL,
    user: str = DEFAULT_GRAFANA_USER,
    password: str = DEFAULT_GRAFANA_PASSWORD,
    timeout: float = 10.0,
) -> tuple[int, dict[str, Any]]:
    """Perform an authenticated GET request against Grafana HTTP API."""
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    token = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Basic {token}",
            "Accept": "application/json",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return int(resp.status), body
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        raise AssertionError(f"Grafana GET {url} failed HTTP {exc.code}: {raw}") from exc
