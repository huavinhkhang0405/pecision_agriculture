"""
Mekong Precision Agriculture - Machine A (Sensor / Edge Node)
Core Edge Daemon: EdgeSensorNode

Architectural Invariants Enforced:
1. Strict contract conformance: telemetry.v1 and heartbeat.v1.
2. Grounded Physical Synthesis: FAO-56 Soil Water Balance + Open-Meteo Live Microclimate.
3. Bounded Queue (default: 5000) with configurable Overflow Policy (DROP_OLDEST) and dropped_events counter.
4. Decoupled clocks: Wall-clock for ISO8601 UTC event timestamps, Monotonic-clock for pacing, rate & uptime.
5. Monotonic sequence integer per message (starts at 1), independent of timestamp.
6. Consumer-inferred OFFLINE: Node only reports internal states (STARTING, HEALTHY, DEGRADED, STOPPING).
7. Transport abstraction: Works with MqttTransport or InMemoryTransport interchangeably.
"""

import os
import sys
import time
import json
import uuid
import yaml
import random
import logging
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional

from src.edge.clock_sync import get_wall_time_iso, get_monotonic_time, MonotonicPacer
from src.edge.transport import TelemetryTransport, InMemoryTransport, MqttTransport
from src.simulation.fao56_water_balance import FAO56WaterBalanceModel
from src.simulation.weather_fetcher import weather_fetcher

logger = logging.getLogger("edge_node")


class BoundedEventQueue:
    """Thread-safe bounded queue with explicit overflow policy and drop accounting."""

    def __init__(self, max_size: int = 5000, overflow_policy: str = "DROP_OLDEST"):
        self.max_size = max(10, int(max_size))
        self.overflow_policy = overflow_policy.upper()
        self._queue = deque()
        self._lock = threading.Lock()
        self.dropped_events_total = 0
        self.total_enqueued = 0
        self.total_dequeued = 0

    def push(self, item: Dict[str, Any]) -> bool:
        """Pushes an item into the queue. Drops according to policy if full."""
        with self._lock:
            self.total_enqueued += 1
            if len(self._queue) >= self.max_size:
                self.dropped_events_total += 1
                if self.overflow_policy == "DROP_OLDEST":
                    self._queue.popleft()
                    self._queue.append(item)
                    return True
                else:
                    return False
            else:
                self._queue.append(item)
                return True

    def pop_batch(self, max_items: int) -> List[Dict[str, Any]]:
        with self._lock:
            batch = []
            count = min(max_items, len(self._queue))
            for _ in range(count):
                batch.append(self._queue.popleft())
                self.total_dequeued += 1
            return batch

    def size(self) -> int:
        with self._lock:
            return len(self._queue)

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "size": len(self._queue),
                "max_size": self.max_size,
                "dropped_events_total": self.dropped_events_total,
                "total_enqueued": self.total_enqueued,
                "total_dequeued": self.total_dequeued
            }


class EdgeSensorNode:
    """Machine A Autonomous Sensor/Edge Node Daemon."""

    def __init__(
        self,
        config_path: str = "configs/edge_node.yaml",
        transport: Optional[TelemetryTransport] = None,
        run_id: Optional[str] = None
    ):
        self.config_path = config_path
        self.config = self._load_config(config_path)

        # Device & Run Identity
        self.device_id = self.config["device"]["device_id"]
        now_utc = datetime.now(timezone.utc)
        self.run_id = run_id or f"demo-{now_utc.strftime('%Y%m%d-%H%M%S')}"

        # Topics
        topics = self.config["mqtt"]["topics"]
        self.topic_telemetry = topics.get("telemetry", f"edge/{self.device_id}/telemetry")
        self.topic_heartbeat = topics.get("heartbeat", f"edge/{self.device_id}/heartbeat")
        self.topic_control = topics.get("control", f"edge/{self.device_id}/control")

        # Telemetry & Pacing Parameters
        self.target_eps = float(self.config["telemetry"]["target_eps"])
        self.batch_dispatch_size = int(self.config["telemetry"].get("batch_dispatch_size", 25))
        self.heartbeat_interval_s = float(self.config["heartbeat"]["interval_seconds"])
        self.min_healthy_eps = float(self.config["heartbeat"]["min_healthy_eps"])
        self.degraded_queue_threshold = int(self.config["heartbeat"].get("degraded_queue_threshold", 1000))

        # Bounded Queue
        q_cfg = self.config.get("queue", {})
        self.queue = BoundedEventQueue(
            max_size=q_cfg.get("max_size", 5000),
            overflow_policy=q_cfg.get("overflow_policy", "DROP_OLDEST")
        )

        # Transport Setup
        if transport:
            self.transport = transport
        else:
            mqtt_cfg = self.config["mqtt"]
            self.transport = MqttTransport(
                broker_host=mqtt_cfg.get("broker_host", "localhost"),
                broker_port=int(mqtt_cfg.get("broker_port", 1883)),
                client_id=f"{self.device_id}_{self.run_id[-6:]}",
                keepalive_seconds=int(mqtt_cfg.get("keepalive_seconds", 60)),
                reconnect_min_backoff_s=float(mqtt_cfg.get("reconnect_min_backoff_seconds", 0.5)),
                reconnect_max_backoff_s=float(mqtt_cfg.get("reconnect_max_backoff_seconds", 15.0))
            )

        # 42 Deployment Pilot Cells
        self.pilot_cells = self._load_pilot_cells(self.config["telemetry"]["cells_config_path"])

        # Grounded FAO-56 physical models for each pilot cell
        self.fao_models = {
            c: FAO56WaterBalanceModel(c, "Phù sa ngọt ven sông")
            for c in self.pilot_cells
        }

        # Monotonic State Counters
        self._sequence_counter = 0
        self._heartbeat_sequence = 0
        self._lock = threading.Lock()
        self.status = "STARTING"

        # Monotonic Clocks
        self.start_monotonic: Optional[float] = None
        self.last_heartbeat_monotonic = 0.0
        self.pacer = MonotonicPacer(target_eps=self.target_eps, batch_size=self.batch_dispatch_size)

        # Operational Metrics
        self.published_events_count = 0
        self.last_rate_eps = 0.0
        self.rate_window_dispatched = 0
        self.rate_window_start = 0.0

        # Threading Flags
        self._running = threading.Event()
        self._worker_threads: List[threading.Thread] = []

    def _load_config(self, path: str) -> Dict[str, Any]:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return yaml.safe_load(f)
        return {
            "device": {"device_id": "EDGE-A01", "source_type": "WOKWI"},
            "telemetry": {"schema_version": "telemetry.v1", "target_eps": 500, "cells_config_path": "configs/deployment_cells.yaml"},
            "heartbeat": {"schema_version": "heartbeat.v1", "interval_seconds": 5.0, "min_healthy_eps": 400.0, "degraded_queue_threshold": 1000},
            "queue": {"max_size": 5000, "overflow_policy": "DROP_OLDEST"},
            "mqtt": {"broker_host": "localhost", "broker_port": 1883, "topics": {"telemetry": "edge/EDGE-A01/telemetry", "heartbeat": "edge/EDGE-A01/heartbeat", "control": "edge/EDGE-A01/control"}}
        }

    def _load_pilot_cells(self, path: str) -> List[str]:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    dep = yaml.safe_load(f)
                return [c["cell_id"] for c in dep.get("cells", [])]
            except Exception as e:
                logger.warning(f"Could not read cells from {path}: {e}")
        return [f"CELL_{i:03d}" for i in range(42)]

    def generate_single_telemetry(self) -> Dict[str, Any]:
        """Generates a strictly compliant telemetry.v1 payload grounded in FAO-56 and Open-Meteo."""
        with self._lock:
            self._sequence_counter += 1
            seq = self._sequence_counter

        cell_id = random.choice(self.pilot_cells)
        wall_time = get_wall_time_iso()

        # Fetch grounded live microclimate from Open-Meteo
        weather = weather_fetcher.get_weather("An Giang")

        # Advance FAO-56 physical soil balance
        model = self.fao_models.get(cell_id)
        if model:
            model.step(
                dt_hours=0.25,
                temp_c=weather["temp_c"],
                humidity_pct=weather["humidity_pct"],
                solar_mj_m2=weather["solar_mj_m2"],
                rain_mm=weather["rain_mm"],
                wind_speed_kmh=weather["wind_kmh"]
            )

        # Generate unique event_id
        event_id = f"01J{int(time.time() * 1000):X}_{seq:07d}_{cell_id}"

        event = {
            "schema_version": "telemetry.v1",
            "run_id": self.run_id,
            "event_id": event_id,
            "cell_id": cell_id,
            "sequence": seq,
            "event_time": wall_time,
            "ingest_hint": None,
            "temperature_c": weather["temp_c"],
            "humidity_pct": weather["humidity_pct"],
            "solar_mj_m2": weather["solar_mj_m2"],
            "rain_mm": weather["rain_mm"],
            "source": self.config["device"].get("source_type", "WOKWI")
        }
        return event

    def generate_single_heartbeat(self) -> Dict[str, Any]:
        """Generates a strictly compliant heartbeat.v1 payload."""
        with self._lock:
            self._heartbeat_sequence += 1
            seq = self._heartbeat_sequence

        uptime_s = int(get_monotonic_time() - self.start_monotonic) if self.start_monotonic else 0
        wall_time = get_wall_time_iso()
        q_stats = self.queue.stats()

        if self.status == "STOPPING" or (self.start_monotonic is not None and not self._running.is_set()):
            status = "STOPPING"
        elif self.start_monotonic is None or not self._running.is_set():
            status = "STARTING"
        elif not self.transport.is_connected():
            status = "DEGRADED"
        elif self.last_rate_eps < self.min_healthy_eps or q_stats["size"] > self.degraded_queue_threshold:
            status = "DEGRADED"
        else:
            status = "HEALTHY"

        self.status = status

        beacon = {
            "schema_version": "heartbeat.v1",
            "device_id": self.device_id,
            "run_id": self.run_id,
            "timestamp": wall_time,
            "sequence": seq,
            "uptime_s": uptime_s,
            "publish_rate_eps": round(self.last_rate_eps, 1),
            "queue_depth": q_stats["size"],
            "dropped_events_total": q_stats["dropped_events_total"],
            "status": status
        }
        return beacon

    def _producer_loop(self):
        """Generates grounded synthetic telemetry into bounded queue with watermark backpressure."""
        watermark = min(500, self.queue.max_size // 4)
        while self._running.is_set():
            if self.queue.size() >= watermark:
                time.sleep(0.005)
                continue
            batch = [self.generate_single_telemetry() for _ in range(self.batch_dispatch_size)]
            for ev in batch:
                self.queue.push(ev)

    def _dispatcher_loop(self):
        """Dispatches telemetry batches via Transport using monotonic pacer."""
        self.pacer.reset()
        self.rate_window_start = get_monotonic_time()
        self.rate_window_dispatched = 0

        while self._running.is_set():
            batch = self.queue.pop_batch(self.batch_dispatch_size)
            if batch:
                for item in batch:
                    payload = json.dumps(item, separators=(",", ":"))
                    success = self.transport.publish(self.topic_telemetry, payload, qos=1)
                    if success:
                        self.published_events_count += 1
                        self.rate_window_dispatched += 1

                self.pacer.pace_batch(len(batch))
            else:
                time.sleep(0.002)

            now_m = get_monotonic_time()
            elapsed = now_m - self.rate_window_start
            if elapsed >= 1.0:
                self.last_rate_eps = self.rate_window_dispatched / elapsed
                self.rate_window_dispatched = 0
                self.rate_window_start = now_m

    def _heartbeat_loop(self):
        """Periodically emits heartbeat.v1 beacon."""
        while self._running.is_set():
            now_m = get_monotonic_time()
            if now_m - self.last_heartbeat_monotonic >= self.heartbeat_interval_s:
                beacon = self.generate_single_heartbeat()
                payload = json.dumps(beacon, separators=(",", ":"))
                self.transport.publish(self.topic_heartbeat, payload, qos=1)
                self.last_heartbeat_monotonic = now_m
            time.sleep(0.2)

    def start(self, wait_connected: bool = True) -> bool:
        """Starts the edge node daemon."""
        logger.info(f"Starting EdgeSensorNode {self.device_id} (run_id={self.run_id})...")
        self.status = "STARTING"
        self.start_monotonic = get_monotonic_time()

        connected = self.transport.connect()
        if not connected and wait_connected:
            logger.warning(f"Transport not immediately connected, daemon will queue locally.")

        self._running.set()

        t_prod = threading.Thread(target=self._producer_loop, name="EdgeProducer", daemon=True)
        t_disp = threading.Thread(target=self._dispatcher_loop, name="EdgeDispatcher", daemon=True)
        t_hb = threading.Thread(target=self._heartbeat_loop, name="EdgeHeartbeat", daemon=True)

        self._worker_threads = [t_prod, t_disp, t_hb]
        for t in self._worker_threads:
            t.start()

        self.last_rate_eps = self.target_eps
        init_beacon = self.generate_single_heartbeat()
        self.transport.publish(self.topic_heartbeat, json.dumps(init_beacon), qos=1)

        logger.info(f"EdgeSensorNode started successfully. Target EPS: {self.target_eps}")
        return True

    def stop(self):
        """Gracefully stops the edge node daemon."""
        logger.info(f"Stopping EdgeSensorNode {self.device_id}...")
        self.status = "STOPPING"
        self._running.clear()

        terminal_beacon = self.generate_single_heartbeat()
        self.transport.publish(self.topic_heartbeat, json.dumps(terminal_beacon), qos=1)

        for t in self._worker_threads:
            t.join(timeout=1.5)

        self.transport.disconnect()
        logger.info(f"EdgeSensorNode stopped. Total published: {self.published_events_count}")

    def get_status_report(self) -> Dict[str, Any]:
        """Returns comprehensive diagnostic status."""
        uptime_s = int(get_monotonic_time() - self.start_monotonic) if self.start_monotonic else 0
        return {
            "device_id": self.device_id,
            "run_id": self.run_id,
            "status": self.status,
            "uptime_s": uptime_s,
            "published_events_count": self.published_events_count,
            "last_rate_eps": round(self.last_rate_eps, 1),
            "sequence": self._sequence_counter,
            "heartbeat_sequence": self._heartbeat_sequence,
            "queue": self.queue.stats(),
            "transport": self.transport.get_metrics(),
            "pilot_cells_count": len(self.pilot_cells)
        }
