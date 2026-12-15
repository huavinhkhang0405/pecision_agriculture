"""
Mekong Precision Agriculture - Machine A (Sensor / Edge Node)
One-Command Sensor Startup Launcher (scripts/start_sensor.py)
"""

import os
import sys
import time
import signal
import argparse

# Add project root
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.edge.clock_sync import check_clock_drift, get_wall_time_iso
from src.edge.transport import MqttTransport, InMemoryTransport
from src.edge.edge_sensor_node import EdgeSensorNode


def main():
    parser = argparse.ArgumentParser(description="Machine A Edge Sensor Node Launcher")
    parser.add_argument("--rate", type=float, default=500.0, help="Target EPS rate (default: 500.0)")
    parser.add_argument("--duration", type=float, default=0.0, help="Run duration in seconds (0 = indefinite)")
    parser.add_argument("--transport", choices=["mqtt", "inmemory"], default="mqtt", help="Transport type")
    parser.add_argument("--broker", type=str, default="localhost", help="MQTT broker host")
    parser.add_argument("--port", type=int, default=1883, help="MQTT broker port")
    parser.add_argument("--test-mode", action="store_true", help="Run in self-test diagnostic mode (InMemory)")
    args = parser.parse_args()

    print("\n" + "=" * 70)
    print("🌾 MEKONG PRECISION AGRICULTURE — MACHINE A (EDGE SENSOR NODE)")
    print("🚀 Standalone Autonomous IoT Telemetry & Heartbeat Daemon")
    print("=" * 70)

    # 1. Clock synchronization check
    clock_res = check_clock_drift()
    print(f"[1] Clock synchronized ({clock_res['method']}, drift={clock_res['drift_ms']}ms)   ✅")

    # 2. Transport initialization
    is_inmemory = args.test_mode or (args.transport == "inmemory")
    if is_inmemory:
        transport = InMemoryTransport(max_retained_messages=25000)
        transport_desc = "InMemoryTransport (Self-Test Mode)"
    else:
        transport = MqttTransport(broker_host=args.broker, broker_port=args.port)
        transport_desc = f"MqttTransport ({args.broker}:{args.port})"
    print(f"[2] Transport initialized ({transport_desc})    ✅")

    # 3. Create Edge Node Daemon
    node = EdgeSensorNode(
        config_path=os.path.join(PROJECT_ROOT, "configs/edge_node.yaml"),
        transport=transport
    )
    node.target_eps = args.rate
    node.pacer.target_eps = args.rate
    print(f"[3] Pilot sensor grid loaded ({len(node.pilot_cells)} cells in An Giang & Dong Thap)        ✅")
    print(f"[4] Run ID created ({node.run_id})      ✅")
    print(f"[5] Bounded queue armed (capacity: {node.queue.max_size}, policy: {node.queue.overflow_policy})       ✅")
    print(f"[6] Heartbeat emitter active (interval: {node.heartbeat_interval_s}s, beacon.v1)    ✅")

    # 4. Start Node
    node.start(wait_connected=False)
    time.sleep(0.5)
    print(f"[7] Rate: ~{args.rate:.0f} eps (Monotonic pacer active)                             ✅")
    print("=" * 70)
    print("📡 Ingestion stream running. Press Ctrl+C to stop gracefully.\n")

    def handle_sigint(sig, frame):
        print("\n[*] Stopping sensor daemon gracefully...")
        node.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_sigint)
    signal.signal(signal.SIGTERM, handle_sigint)

    start_time = time.monotonic()
    last_print = start_time

    try:
        while True:
            time.sleep(1.0)
            now = time.monotonic()
            if args.duration > 0 and (now - start_time) >= args.duration:
                print(f"[*] Target duration ({args.duration}s) reached.")
                break

            if now - last_print >= 5.0:
                rep = node.get_status_report()
                q = rep["queue"]
                print(f"  [{rep['uptime_s']:4d}s] Published: {rep['published_events_count']:7,d} | Rate: {rep['last_rate_eps']:5.1f} eps | Q-Depth: {q['size']:4d} | Drops: {q['dropped_events_total']} | Status: {rep['status']}")
                last_print = now

    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
        rep = node.get_status_report()
        print("\n" + "=" * 70)
        print(f"🏁 RUN COMPLETE: {rep['published_events_count']:,} events transmitted | Drops: {rep['queue']['dropped_events_total']}")
        print("=" * 70)


if __name__ == "__main__":
    main()
