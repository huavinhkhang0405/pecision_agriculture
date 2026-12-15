"""
Mekong Precision Agriculture - Machine A (Sensor / Edge Node)
Acceptance & Invariant Unit Test Suite (tests/test_edge_node.py)

Covers 6 Crucial System Invariants:
T1 - Schema Conformance (telemetry.v1 & heartbeat.v1 via jsonschema)
T2 - Sequence Monotonicity (atomic, strictly increasing, no duplicates)
T3 - Bounded Queue & Overflow Policy (DROP_OLDEST + dropped_events_total accounting)
T4 - Wall-Clock vs Monotonic Clock Isolation
T5 - Heartbeat State Machine (STARTING -> HEALTHY -> DEGRADED -> STOPPING, consumer-inferred OFFLINE)
T6 - Transport Disconnect & Reconnect Recovery
"""

import os
import sys
import time
import json
import unittest
import jsonschema

# Ensure project root is in python path
PROJECT_ROOT = "/home/rockyhua/projects/pecision_agriculture"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.edge.clock_sync import get_wall_time_iso, get_monotonic_time, MonotonicPacer
from src.edge.transport import InMemoryTransport
from src.edge.edge_sensor_node import EdgeSensorNode, BoundedEventQueue


class TestMachineAEdgeNode(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        # Load JSON Schemas
        telemetry_schema_path = os.path.join(PROJECT_ROOT, "configs/schemas/telemetry.v1.json")
        heartbeat_schema_path = os.path.join(PROJECT_ROOT, "configs/schemas/heartbeat.v1.json")

        with open(telemetry_schema_path, "r", encoding="utf-8") as f:
            cls.telemetry_schema = json.load(f)
        with open(heartbeat_schema_path, "r", encoding="utf-8") as f:
            cls.heartbeat_schema = json.load(f)

    def setUp(self):
        self.transport = InMemoryTransport(max_retained_messages=15000)
        self.node = EdgeSensorNode(
            config_path=os.path.join(PROJECT_ROOT, "configs/edge_node.yaml"),
            transport=self.transport,
            run_id="demo-20260913-193000"
        )

    def tearDown(self):
        if self.node._running.is_set():
            self.node.stop()
        self.transport.clear()

    # =========================================================================
    # T1: Strict Schema Conformance
    # =========================================================================
    def test_t1_schema_conformance(self):
        """T1: 100 generated telemetry events and 5 heartbeats must strictly conform to JSON schemas."""
        for _ in range(100):
            event = self.node.generate_single_telemetry()
            # Must validate without raising ValidationError
            jsonschema.validate(instance=event, schema=self.telemetry_schema)
            self.assertEqual(event["schema_version"], "telemetry.v1")
            self.assertTrue(event["cell_id"].startswith("CELL_"))
            self.assertIn(event["source"], ["WOKWI", "SENSOR", "SYNTHETIC_EDGE"])

        for _ in range(5):
            beacon = self.node.generate_single_heartbeat()
            jsonschema.validate(instance=beacon, schema=self.heartbeat_schema)
            self.assertEqual(beacon["schema_version"], "heartbeat.v1")
            self.assertIn(beacon["status"], ["STARTING", "HEALTHY", "DEGRADED", "STOPPING"])

    # =========================================================================
    # T2: Sequence Monotonicity
    # =========================================================================
    def test_t2_sequence_monotonicity(self):
        """T2: Sequence numbers must start at 1 and increment monotonically without gaps or duplicates."""
        count = 2500
        sequences = []
        event_ids = set()

        for _ in range(count):
            event = self.node.generate_single_telemetry()
            seq = event["sequence"]
            sequences.append(seq)
            event_ids.add(event["event_id"])

        # Check start and strictly monotonic step +1
        self.assertEqual(sequences[0], 1)
        self.assertEqual(sequences[-1], count)
        for i in range(1, count):
            self.assertEqual(sequences[i], sequences[i - 1] + 1)

        # Check unique event IDs (dedup invariant)
        self.assertEqual(len(event_ids), count)

    # =========================================================================
    # T3: Bounded Queue & Overflow Policy (DROP_OLDEST)
    # =========================================================================
    def test_t3_bounded_queue_overflow_drop_oldest(self):
        """T3: Bounded queue must cap at max_size and drop oldest items while tracking drop counter."""
        q = BoundedEventQueue(max_size=500, overflow_policy="DROP_OLDEST")
        self.assertEqual(q.size(), 0)

        # Push 800 events (overflow by 300)
        for i in range(1, 801):
            q.push({"seq": i, "payload": f"data_{i}"})

        stats = q.stats()
        self.assertEqual(stats["size"], 500)
        self.assertEqual(stats["max_size"], 500)
        self.assertEqual(stats["dropped_events_total"], 300)
        self.assertEqual(stats["total_enqueued"], 800)

        # First item popped must be #301 (1..300 were dropped)
        batch = q.pop_batch(10)
        self.assertEqual(batch[0]["seq"], 301)
        self.assertEqual(batch[9]["seq"], 310)

    # =========================================================================
    # T4: Clock Isolation (Wall-clock vs Monotonic-clock)
    # =========================================================================
    def test_t4_clock_isolation(self):
        """T4: Monotonic pacing must be decoupled from wall-clock string format."""
        wall_str = get_wall_time_iso()
        self.assertTrue(wall_str.endswith("Z"))
        self.assertIn("T", wall_str)

        m1 = get_monotonic_time()
        time.sleep(0.02)
        m2 = get_monotonic_time()
        self.assertGreater(m2, m1)

        # Pacer maintains step regardless of timestamp formatting
        pacer = MonotonicPacer(target_eps=500.0, batch_size=25)
        pacer.reset()
        jitter = pacer.pace_batch(25)
        self.assertIsInstance(jitter, float)

    # =========================================================================
    # T5: Heartbeat State Machine Transitions
    # =========================================================================
    def test_t5_heartbeat_state_machine(self):
        """T5: Node must emit internal states (HEALTHY/DEGRADED/STOPPING) and never emit OFFLINE."""
        # 1. Starting state
        beacon_start = self.node.generate_single_heartbeat()
        self.assertIn(beacon_start["status"], ["STARTING", "HEALTHY", "DEGRADED"])
        self.assertNotEqual(beacon_start["status"], "OFFLINE")

        # 2. Healthy state (rate >= 400 eps, queue low)
        self.node.start_monotonic = get_monotonic_time()
        self.node._running.set()
        self.transport.connect()
        self.node.last_rate_eps = 498.5
        beacon_healthy = self.node.generate_single_heartbeat()
        self.assertEqual(beacon_healthy["status"], "HEALTHY")

        # 3. Degraded state (rate < 400 eps)
        self.node.last_rate_eps = 250.0
        beacon_degraded = self.node.generate_single_heartbeat()
        self.assertEqual(beacon_degraded["status"], "DEGRADED")

        # 4. Stopping state
        self.node._running.clear()
        beacon_stopping = self.node.generate_single_heartbeat()
        self.assertEqual(beacon_stopping["status"], "STOPPING")
        self.assertNotEqual(beacon_stopping["status"], "OFFLINE")

    # =========================================================================
    # T6: Transport Disconnect & Reconnect Recovery
    # =========================================================================
    def test_t6_transport_disconnect_reconnect(self):
        """T6: When transport is disconnected, events buffer locally; on reconnect, node resumes."""
        self.node.start(wait_connected=True)
        time.sleep(0.3)

        # Normal delivery
        initial_published = self.transport.total_published
        self.assertGreater(initial_published, 0)

        # Simulate network failure
        self.transport.simulate_disconnect()
        time.sleep(0.3)
        self.assertFalse(self.transport.is_connected())

        # Simulate recovery
        self.transport.simulate_reconnect()
        time.sleep(0.3)
        self.assertTrue(self.transport.is_connected())

        self.node.stop()
        final_published = self.transport.total_published
        self.assertGreater(final_published, initial_published)


if __name__ == "__main__":
    unittest.main()
