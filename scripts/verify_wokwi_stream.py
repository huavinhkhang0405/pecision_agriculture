"""
Verification & Bridge Consumer for Wokwi ESP32 Edge Node
Subscribes to MQTT topics, verifies strict JSON Schemas (telemetry.v1 and heartbeat.v1).
"""

import sys
import os
import json
import argparse
import jsonschema
import paho.mqtt.client as mqtt

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

# Load Contract Schemas
with open(os.path.join(PROJECT_ROOT, "configs", "schemas", "telemetry.v1.json"), "r") as f:
    TELEMETRY_SCHEMA = json.load(f)

with open(os.path.join(PROJECT_ROOT, "configs", "schemas", "heartbeat.v1.json"), "r") as f:
    HEARTBEAT_SCHEMA = json.load(f)

total_telemetry = 0
total_heartbeat = 0
total_errors = 0


def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print("[✓] Connected to MQTT Broker successfully!")
        client.subscribe("edge/EDGE-A01/#")
        print("[*] Subscribed to topic pattern: edge/EDGE-A01/#")
        print("[*] Waiting for Wokwi ESP32 live messages...\n" + "-" * 75)
    else:
        print(f"[!] Connection failed with error code: {rc}")


def on_message(client, userdata, msg):
    global total_telemetry, total_heartbeat, total_errors
    topic = msg.topic
    payload_str = msg.payload.decode("utf-8")

    try:
        data = json.loads(payload_str)
    except Exception as e:
        print(f"[ERROR] Malformed JSON from {topic}: {e}")
        total_errors += 1
        return

    if "telemetry" in topic:
        try:
            jsonschema.validate(instance=data, schema=TELEMETRY_SCHEMA)
            total_telemetry += 1
            print(f"[✓ TELEMETRY #{data.get('sequence')}] Cell: {data.get('cell_id')} | "
                  f"Temp: {data.get('temperature_c')}°C | Hum: {data.get('humidity_pct')}% | "
                  f"Solar: {data.get('solar_mj_m2')} MJ/m² | Rain: {data.get('rain_mm')} mm | "
                  f"Time: {data.get('event_time')}")
        except jsonschema.ValidationError as ve:
            print(f"[SCHEMA ERROR] Telemetry validation failed: {ve.message}")
            total_errors += 1

    elif "heartbeat" in topic:
        try:
            jsonschema.validate(instance=data, schema=HEARTBEAT_SCHEMA)
            total_heartbeat += 1
            print(f"[♥ HEARTBEAT #{data.get('sequence')}] Device: {data.get('device_id')} | "
                  f"Uptime: {data.get('uptime_s')}s | Status: {data.get('status')} | "
                  f"Rate: {data.get('publish_rate_eps')} EPS")
        except jsonschema.ValidationError as ve:
            print(f"[SCHEMA ERROR] Heartbeat validation failed: {ve.message}")
            total_errors += 1


def main():
    parser = argparse.ArgumentParser(description="Wokwi ESP32 MQTT Stream Verifier")
    parser.add_argument("--broker", type=str, default="broker.emqx.io", help="MQTT Broker host (default: broker.emqx.io)")
    parser.add_argument("--port", type=int, default=1883, help="MQTT Broker port (default: 1883)")
    args = parser.parse_args()

    print("\n" + "=" * 75)
    print("🌾 MEKONG PRECISION AGRICULTURE — WOKWI STREAM VERIFIER")
    print(f"📡 Broker: {args.broker}:{args.port}")
    print("=" * 75)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2 if hasattr(mqtt, "CallbackAPIVersion") else 0, "verifier_client")
    client.on_connect = on_connect
    client.on_message = on_message

    try:
        client.connect(args.broker, args.port, 60)
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n" + "=" * 75)
        print(f"📊 SUMMARY: Telemetry valid: {total_telemetry} | Heartbeat valid: {total_heartbeat} | Errors: {total_errors}")
        print("=" * 75)


if __name__ == "__main__":
    main()
