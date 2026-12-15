"""
Mekong Precision Agriculture - Machine A (ESP32 Multi-Node Network Simulator)
Simulates a real-time network of 42 ESP32 IoT Sensor Stations across An Giang & Dong Thap.
Features:
1. Physical FAO-56 Soil Water Balance engine embedded in each node.
2. Microclimate driven by live Open-Meteo Weather API (with robust offline fallback).
3. Publishes strictly compliant telemetry.v1 & heartbeat.v1 events over MQTT or InMemory.
4. Generates Closed-Loop AWD (Alternate Wetting and Drying) irrigation simulation.
"""

import os
import sys
import time
import math
import json
import yaml
import random
import signal
import argparse
import urllib.request
from datetime import datetime, timezone
from typing import Dict, Any, List

PROJECT_DIR = "/home/rockyhua/projects/pecision_agriculture"
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from src.simulation.fao56_water_balance import FAO56WaterBalanceModel
from src.edge.clock_sync import get_wall_time_iso, get_monotonic_time, MonotonicPacer
from src.edge.transport import MqttTransport, InMemoryTransport


class WeatherFetcher:
    """Fetches and caches live microclimate from Open-Meteo for Mekong regions."""
    def __init__(self, cache_ttl_sec: int = 900):
        self.cache_ttl = cache_ttl_sec
        self.last_fetch_time = 0.0
        self.cached_weather = {
            "An Giang": {"temp_c": 30.5, "humidity_pct": 74.0, "solar_mj_m2": 21.0, "rain_mm": 0.0, "wind_kmh": 8.0},
            "Dong Thap": {"temp_c": 31.0, "humidity_pct": 76.0, "solar_mj_m2": 20.5, "rain_mm": 0.0, "wind_kmh": 7.5}
        }

    def get_weather(self, province: str = "An Giang", lat: float = 10.38, lon: float = 105.44) -> Dict[str, float]:
        now = time.time()
        if now - self.last_fetch_time > self.cache_ttl:
            try:
                url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=temperature_2m,relative_humidity_2m,precipitation,rain,wind_speed_10m,shortwave_radiation&timezone=Asia%2FHo_Chi_Minh"
                req = urllib.request.Request(url, headers={"User-Agent": "MekongAgri/1.0"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    if resp.status == 200:
                        data = json.loads(resp.read().decode())
                        curr = data.get("current", {})
                        temp = float(curr.get("temperature_2m", 30.0))
                        hum = float(curr.get("relative_humidity_2m", 75.0))
                        rain = float(curr.get("precipitation", 0.0))
                        wind = float(curr.get("wind_speed_10m", 8.0))
                        rad_w = float(curr.get("shortwave_radiation", 300.0))
                        rad_mj = max(0.0, rad_w * 0.0036 * 6.0)

                        self.cached_weather[province] = {
                            "temp_c": round(temp, 1),
                            "humidity_pct": round(hum, 1),
                            "solar_mj_m2": round(rad_mj, 1),
                            "rain_mm": round(rain, 1),
                            "wind_kmh": round(wind, 1)
                        }
                        self.last_fetch_time = now
            except Exception:
                pass

        base = self.cached_weather.get(province, self.cached_weather["An Giang"])
        return {
            "temp_c": round(base["temp_c"] + random.uniform(-0.5, 0.5), 2),
            "humidity_pct": round(max(40.0, min(99.0, base["humidity_pct"] + random.uniform(-2.0, 2.0))), 1),
            "solar_mj_m2": round(max(0.0, base["solar_mj_m2"] + random.uniform(-0.8, 0.8)), 2),
            "rain_mm": base["rain_mm"],
            "wind_kmh": round(max(1.0, base["wind_kmh"] + random.uniform(-1.0, 1.0)), 1)
        }


class VirtualESP32Station:
    """Represents a physical IoT station deployed on a pilot cell."""
    def __init__(self, cell_config: Dict[str, Any]):
        self.cell_id = cell_config["cell_id"]
        self.station_code = cell_config.get("station_code", f"STN-MK-{self.cell_id}")
        self.province = cell_config.get("province", "An Giang")
        self.lat = cell_config.get("latitude", 10.38)
        self.lon = cell_config.get("longitude", 105.44)
        self.soil_type = cell_config.get("soil_type", "Phù sa ngọt ven sông")
        
        cell_idx = int(self.cell_id.split("_")[-1]) if "_" in self.cell_id else 0
        init_base = 0.33 + 0.08 * math.sin(cell_idx * 0.5)
        if cell_idx % 8 == 0:
            init_base = 0.22
            
        self.fao_model = FAO56WaterBalanceModel(
            cell_id=self.cell_id,
            soil_type=self.soil_type,
            init_swvl1=init_base,
            init_swvl2=init_base + 0.03,
            init_swvl3=init_base + 0.05
        )
        
        self.valve_open = False
        self.sequence = 0
        self.heartbeat_sequence = 0
        self.total_published = 0

    def update_physics(self, weather: Dict[str, float], dt_hours: float = 0.5) -> Dict[str, Any]:
        """Steps forward the FAO-56 water balance."""
        irrigation_mm = 15.0 if self.valve_open else 0.0
        res = self.fao_model.step(
            dt_hours=dt_hours,
            temp_c=weather["temp_c"],
            humidity_pct=weather["humidity_pct"],
            solar_mj_m2=weather["solar_mj_m2"],
            rain_mm=weather["rain_mm"],
            irrigation_mm=irrigation_mm,
            wind_speed_kmh=weather["wind_kmh"]
        )
        
        if res["status"] == "CRITICAL_DRY" and not self.valve_open:
            self.valve_open = True
        elif res["rootzone_moisture"] >= 0.36 and self.valve_open:
            self.valve_open = False
            
        return res

    def build_telemetry(self, weather: Dict[str, float], run_id: str) -> Dict[str, Any]:
        """Builds strictly compliant telemetry.v1 event payload."""
        self.sequence += 1
        wall_time = get_wall_time_iso()
        event_id = f"evt-esp32-{self.sequence:07d}_{self.cell_id}"

        return {
            "schema_version": "telemetry.v1",
            "run_id": run_id,
            "event_id": event_id,
            "cell_id": self.cell_id,
            "sequence": self.sequence,
            "event_time": wall_time,
            "ingest_hint": None,
            "temperature_c": weather["temp_c"],
            "humidity_pct": weather["humidity_pct"],
            "solar_mj_m2": weather["solar_mj_m2"],
            "rain_mm": weather["rain_mm"],
            "source": "WOKWI"
        }

    def build_heartbeat(self, run_id: str, uptime_s: int) -> Dict[str, Any]:
        """Builds strictly compliant heartbeat.v1 event payload."""
        self.heartbeat_sequence += 1
        wall_time = get_wall_time_iso()

        return {
            "schema_version": "heartbeat.v1",
            "device_id": self.station_code,
            "run_id": run_id,
            "timestamp": wall_time,
            "sequence": self.heartbeat_sequence,
            "status": "HEALTHY",
            "uptime_s": uptime_s,
            "publish_rate_eps": 1.0,
            "queue_depth": 0,
            "dropped_events_total": 0,
            "reconnect_count": 0,
            "clock_drift_ms": 1.2
        }


def run_simulator(rate: float = 10.0, duration: float = 0.0, transport_type: str = "inmemory", broker: str = "localhost", port: int = 1883):
    run_id = f"demo-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}-esp32net"
    
    pilot_cells_path = os.path.join(PROJECT_DIR, "stitch_smart_irrigation_decision_platform/src/data/pilot_cells.json")
    with open(pilot_cells_path, "r", encoding="utf-8") as f:
        pilot_cells = json.load(f)

    stations = [VirtualESP32Station(c) for c in pilot_cells]
    weather_service = WeatherFetcher(cache_ttl_sec=600)

    if transport_type == "mqtt":
        transport = MqttTransport(broker_host=broker, broker_port=port)
    else:
        transport = InMemoryTransport(max_retained_messages=50000)

    transport.connect()

    print("\n" + "=" * 78)
    print("🌾 MEKONG PRECISION AGRICULTURE — ESP32 MULTI-STATION NETWORK SIMULATOR")
    print(f"📡 Stations: {len(stations)} Pilot Cells (An Giang & Dong Thap)")
    print(f"⚙️ Physics Engine: FAO-56 Soil Water Balance | Weather: Open-Meteo Live API")
    print(f"🚀 Transport: {transport.__class__.__name__} | Rate: {rate} EPS | RunID: {run_id}")
    print("=" * 78 + "\n")

    start_monotonic = get_monotonic_time()
    pacer = MonotonicPacer(target_eps=rate, batch_size=1)
    total_dispatched = 0

    running = True
    def handle_sigint(sig, frame):
        nonlocal running
        print("\n[!] Stopping simulator gracefully...")
        running = False
    signal.signal(signal.SIGINT, handle_sigint)

    try:
        while running:
            station = random.choice(stations)
            weather = weather_service.get_weather(station.province, station.lat, station.lon)
            phys = station.update_physics(weather, dt_hours=0.25)
            
            payload = station.build_telemetry(weather, run_id)
            topic = f"edge/{station.station_code}/telemetry"
            transport.publish(topic, payload, qos=1)
            total_dispatched += 1

            if total_dispatched % 50 == 0:
                hb = station.build_heartbeat(run_id, int(get_monotonic_time() - start_monotonic))
                transport.publish(f"edge/{station.station_code}/heartbeat", hb, qos=1)

            if total_dispatched % 100 == 0:
                uptime = int(get_monotonic_time() - start_monotonic)
                critical_count = sum(1 for s in stations if s.fao_model.rootzone_moisture < 0.24)
                valves_open_count = sum(1 for s in stations if s.valve_open)
                avg_moisture = sum(s.fao_model.rootzone_moisture for s in stations) / len(stations)
                
                print(f"⏱️ [{uptime:3d}s] TX: {total_dispatched:5d} msgs | "
                      f"Sample {station.cell_id}: Temp {weather['temp_c']}°C, Hum {weather['humidity_pct']}%, Rain {weather['rain_mm']}mm | "
                      f"SWVL1: {phys['swvl1']:.3f}, Rootzone: {phys['rootzone_moisture']:.3f} | "
                      f"Dry Cells: {critical_count:2d}/{len(stations)} | Active Valves: {valves_open_count:2d} | Avg VWC: {avg_moisture:.3f}")

            pacer.pace_batch(1)
            if duration > 0 and (get_monotonic_time() - start_monotonic) >= duration:
                break
    finally:
        transport.disconnect()
        uptime = int(get_monotonic_time() - start_monotonic)
        print(f"\n[✓] Simulation completed: {total_dispatched} events dispatched in {uptime}s.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mekong Pilot ESP32 Network Simulator")
    parser.add_argument("--rate", type=float, default=20.0, help="Target EPS rate (default: 20.0)")
    parser.add_argument("--duration", type=float, default=0.0, help="Duration in seconds (0 = indefinite)")
    parser.add_argument("--transport", choices=["mqtt", "inmemory"], default="inmemory", help="Transport type")
    parser.add_argument("--broker", type=str, default="localhost", help="MQTT broker host")
    parser.add_argument("--port", type=int, default=1883, help="MQTT broker port")
    args = parser.parse_args()

    run_simulator(rate=args.rate, duration=args.duration, transport_type=args.transport, broker=args.broker, port=args.port)
