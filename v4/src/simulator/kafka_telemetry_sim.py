"""
IoT Telemetry Simulator cho V4.0 Lean Edition (500 Trạm - 42 Ô An Giang & Đồng Tháp).

- Đọc danh mục trạm từ `v4/configs/stations_500.yaml` vào cấu trúc `slots=True` gọn nhẹ.
- Xuất payload chuẩn `telemetry.v4.json` (`event_uuid` UUID v4 độc lập, `cell_id` dạng `CELL_xxx`).
- Hỗ trợ `--dry-run` (không cần Kafka) và chế độ Kafka Producer (`confluent-kafka`).
- Hỗ trợ kịch bản `EC_w` cực đoan, `rain_flag`, và tiêm tỷ lệ nhỏ bản tin trễ (10-90s) / lỗi biên.
"""

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sys
import time
from typing import Optional
import uuid

import yaml

DEFAULT_STATIONS_PATH = Path(__file__).resolve().parents[2] / "configs" / "stations_500.yaml"


@dataclass(slots=True)
class StationState:
    """Trạng thái vật lý gọn nhẹ theo từng trạm bơm ảo."""

    station_id: str
    cell_id: str
    salinity_risk_tier: str
    vwc: float
    ec_w: float
    rain_flag: bool = False


def load_station_states(
    stations_path: Path = DEFAULT_STATIONS_PATH,
    seed: int = 42,
) -> list[StationState]:
    """Nạp 500 trạm từ YAML thành danh sách StationState với khởi tạo tất định."""
    with Path(stations_path).open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    rng = random.Random(seed)
    states: list[StationState] = []
    for stn in data["stations"]:
        tier = stn.get("salinity_risk_tier", "LOW")
        base_ec = rng.uniform(0.8, 1.8) if tier == "HIGH" else rng.uniform(0.2, 0.9)
        states.append(
            StationState(
                station_id=stn["station_id"],
                cell_id=stn["cell_id"],
                salinity_risk_tier=tier,
                vwc=round(rng.uniform(0.24, 0.38), 4),
                ec_w=round(base_ec, 3),
                rain_flag=False,
            )
        )
    return states


def step_station_telemetry(
    stn: StationState,
    rng: random.Random,
    now_utc: datetime,
    extreme_ec_prob: float = 0.08,
    late_prob: float = 0.05,
    invalid_prob: float = 0.0,
) -> str:
    """Cập nhật trạng thái 1 trạm và trả về chuỗi JSON telemetry.v4 (hoặc bản tin tiêm lỗi)."""
    stn.rain_flag = rng.random() < 0.15

    # Cập nhật độ ẩm đất VWC trong [0.16, 0.52]
    delta_vwc = rng.uniform(0.005, 0.025) if stn.rain_flag else -rng.uniform(0.001, 0.008)
    stn.vwc = round(min(0.52, max(0.16, stn.vwc + delta_vwc)), 4)

    # Kịch bản xâm nhập mặn EC_w cực đoan (theo tầng rủi ro)
    is_extreme = rng.random() < extreme_ec_prob
    if is_extreme:
        stn.ec_w = round(rng.uniform(3.5, 6.8), 3)
    elif stn.rain_flag:
        stn.ec_w = round(max(0.15, stn.ec_w * rng.uniform(0.75, 0.92)), 3)
    else:
        drift = rng.uniform(-0.08, 0.12)
        cap = 2.6 if stn.salinity_risk_tier == "HIGH" else 1.4
        stn.ec_w = round(min(cap, max(0.15, stn.ec_w + drift)), 3)

    event_time = now_utc
    if rng.random() < late_prob:
        event_time = now_utc - timedelta(seconds=rng.randint(10, 90))

    payload: dict = {
        "schema_version": "telemetry.v4",
        "event_uuid": str(uuid.uuid4()),
        "station_id": stn.station_id,
        "cell_id": stn.cell_id,
        "raw_event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "EC_w": stn.ec_w,
        "VWC": stn.vwc,
        "rain_flag": stn.rain_flag,
    }

    if invalid_prob > 0.0 and rng.random() < invalid_prob:
        fault_kind = rng.randint(0, 2)
        if fault_kind == 0:
            payload["EC_w"] = -0.5
        elif fault_kind == 1:
            payload["raw_event_time"] = (now_utc - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            return '{"schema_version": "telemetry.v4", "broken_json"'

    return json.dumps(payload, separators=(",", ":"))


def run_simulation(
    stations_path: Path = DEFAULT_STATIONS_PATH,
    rate: float = 50.0,
    duration_sec: float = 2.0,
    dry_run: bool = True,
    output_path: Optional[Path] = None,
    bootstrap_servers: str = "localhost:9092",
    topic: str = "sensor_data",
    extreme_ec_prob: float = 0.08,
    late_prob: float = 0.05,
    invalid_prob: float = 0.0,
    seed: int = 42,
) -> int:
    """Chạy simulator phát bản tin theo tốc độ `--rate` trong `--duration` giây."""
    if rate <= 0 or duration_sec <= 0:
        raise ValueError("rate and duration_sec must be positive.")

    states = load_station_states(stations_path=stations_path, seed=seed)
    rng = random.Random(seed)
    total_target = max(1, int(round(rate * duration_sec)))
    interval = 1.0 / rate

    producer = None
    if not dry_run:
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": bootstrap_servers, "linger.ms": 10})

    out_file = None
    if dry_run and output_path is not None:
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        out_file = Path(output_path).open("w", encoding="utf-8", newline="\n")

    sent = 0
    start_mono = time.monotonic()
    try:
        for i in range(total_target):
            stn = states[i % len(states)]
            now_utc = datetime.now(timezone.utc)
            msg = step_station_telemetry(
                stn=stn,
                rng=rng,
                now_utc=now_utc,
                extreme_ec_prob=extreme_ec_prob,
                late_prob=late_prob,
                invalid_prob=invalid_prob,
            )

            if dry_run:
                if out_file is not None:
                    out_file.write(msg + "\n")
                else:
                    sys.stdout.write(msg + "\n")
            else:
                producer.produce(topic=topic, key=stn.station_id.encode("utf-8"), value=msg.encode("utf-8"))
                if (i + 1) % 50 == 0:
                    producer.poll(0)

            sent += 1
            next_due = start_mono + (i + 1) * interval
            sleep_sec = next_due - time.monotonic()
            if sleep_sec > 0:
                time.sleep(sleep_sec)
    finally:
        if out_file is not None:
            out_file.close()
        if producer is not None:
            producer.flush(timeout=10.0)

    return sent


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="V4.0 IoT Telemetry Simulator (500 Stations)")
    parser.add_argument("--stations", type=Path, default=DEFAULT_STATIONS_PATH)
    parser.add_argument("--rate", type=float, default=50.0, help="Messages per second (default: 50)")
    parser.add_argument("--duration", type=float, default=10.0, help="Duration in seconds (default: 10)")
    parser.add_argument("--dry-run", action="store_true", help="Write JSONL without Kafka")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSONL output file for --dry-run")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--topic", type=str, default="sensor_data")
    parser.add_argument("--extreme-ec-prob", type=float, default=0.08)
    parser.add_argument("--late-prob", type=float, default=0.05)
    parser.add_argument("--invalid-prob", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    sent = run_simulation(
        stations_path=args.stations,
        rate=args.rate,
        duration_sec=args.duration,
        dry_run=args.dry_run,
        output_path=args.output,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        extreme_ec_prob=args.extreme_ec_prob,
        late_prob=args.late_prob,
        invalid_prob=args.invalid_prob,
        seed=args.seed,
    )
    print(f"Simulator finished: {sent} messages emitted (dry_run={args.dry_run}).", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
