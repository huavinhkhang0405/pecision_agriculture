"""
IoT Telemetry Simulator cho V4.0 Lean Edition (500 Trạm - 42 Ô An Giang & Đồng Tháp).

Hỗ trợ 6 chế độ (`--mode`):
- `standard`: Phát ổn định theo `--rate` và `--duration` (mặc định Sprint 1).
- `burst`: PoC P2 — Phát tốc độ cao 60.000-100.000+ bản tin tạo lag thật trên Kafka.
- `tidal_salinity`: PoC P4 — Chu kỳ triều bán nhật ~12,42h + đột biến xâm nhập mặn EC_w >= 3.0 dS/m.
- `late_events`: PoC P4 — Tiêm có kiểm soát bản tin trễ 10-90s xen kẽ bản tin đúng giờ.
- `boundary_faults`: PoC P2/P3/DLQ — Tiêm đủ lỗi biên [-24h, +5s], schema, unknown cell, JSON gãy & trùng UUID.
- `silence_gap_96h`: PoC P4 — Bước nhảy im lặng 96 giờ giữa 2 cụm sự kiện hợp lệ.
"""

import argparse
import json
import math
import random
import sys
import time
import uuid
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

try:
    VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
except ZoneInfoNotFoundError:
    VN_TZ = timezone(timedelta(hours=7))

DEFAULT_STATIONS_PATH = Path(__file__).resolve().parents[2] / "configs" / "stations_500.yaml"
SEMIDIURNAL_TIDAL_PERIOD_HOURS = 12.42
VALID_MODES = (
    "standard",
    "burst",
    "tidal_salinity",
    "late_events",
    "boundary_faults",
    "silence_gap_96h",
    "utc7_rollover",
    "sensor_conflicts",
)


@dataclass(slots=True)
class StationState:
    """Trạng thái vật lý gọn nhẹ theo từng trạm bơm ảo."""

    station_id: str
    cell_id: str
    salinity_risk_tier: str
    vwc: float
    ec_w: float
    tidal_phase_rad: float = 0.0
    rain_flag: bool = False


def load_station_states(
    stations_path: Path = DEFAULT_STATIONS_PATH,
    seed: int = 42,
) -> list[StationState]:
    """Nạp 500 trạm từ YAML thành danh sách StationState với khởi tạo tất định."""
    with Path(stations_path).open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    rng = random.Random(seed)
    stations = data["stations"]
    total = max(1, len(stations))
    states: list[StationState] = []
    for idx, stn in enumerate(stations):
        tier = stn.get("salinity_risk_tier", "LOW")
        base_ec = rng.uniform(0.8, 1.8) if tier == "HIGH" else rng.uniform(0.2, 0.9)
        states.append(
            StationState(
                station_id=stn["station_id"],
                cell_id=stn["cell_id"],
                salinity_risk_tier=tier,
                vwc=round(rng.uniform(0.24, 0.38), 4),
                ec_w=round(base_ec, 3),
                tidal_phase_rad=round(2.0 * math.pi * idx / total, 5),
                rain_flag=False,
            )
        )
    return states


def _build_valid_payload(
    stn: StationState,
    event_time: datetime,
    event_uuid: str | None = None,
) -> dict:
    return {
        "schema_version": "telemetry.v4",
        "event_uuid": event_uuid or str(uuid.uuid4()),
        "station_id": stn.station_id,
        "cell_id": stn.cell_id,
        "raw_event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "EC_w": stn.ec_w,
        "VWC": stn.vwc,
        "rain_flag": stn.rain_flag,
    }


def _inject_fault_payload(
    payload: dict,
    now_utc: datetime,
    fault_idx: int,
    duplicate_uuid: str | None = None,
) -> str:
    """Biến đổi payload thành một trong các ca lỗi DLQ chuẩn của ContractValidator hoặc trùng UUID."""
    kind = fault_idx % 8
    if kind == 0:
        # OUT_OF_BOUNDS_TIMESTAMP (future > +5s)
        payload["raw_event_time"] = (now_utc + timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    elif kind == 1:
        # OUT_OF_BOUNDS_TIMESTAMP (past < -24h)
        payload["raw_event_time"] = (now_utc - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    elif kind == 2:
        # MISSING_REQUIRED_FIELDS
        del payload["EC_w"]
    elif kind == 3:
        # SCHEMA_VALIDATION_FAILED (negative EC_w)
        payload["EC_w"] = -0.5
    elif kind == 4:
        # SCHEMA_VALIDATION_FAILED (VWC > 1.0)
        payload["VWC"] = 1.25
    elif kind == 5:
        # UNKNOWN_CELL_ID (passes regex ^CELL_[0-9]{3}$ but outside 0..41)
        payload["cell_id"] = "CELL_099"
    elif kind == 6:
        # SCHEMA_VALIDATION_FAILED / INVALID_EVENT_UUID
        payload["event_uuid"] = "not-a-valid-uuid"
    else:
        # MALFORMED_JSON
        return '{"schema_version": "telemetry.v4", "broken_json"'

    if duplicate_uuid is not None and fault_idx % 16 == 15:
        # Ca trùng event_uuid hợp lệ để kiểm chứng P3 idempotency / Q3 dedup
        valid_dup = dict(payload)
        valid_dup["event_uuid"] = duplicate_uuid
        return json.dumps(valid_dup, separators=(",", ":"))

    return json.dumps(payload, separators=(",", ":"))


def step_station_telemetry(
    stn: StationState,
    rng: random.Random,
    now_utc: datetime,
    extreme_ec_prob: float = 0.08,
    late_prob: float = 0.05,
    invalid_prob: float = 0.0,
    mode: str = "standard",
    tidal_hour: float = 0.0,
    fault_idx: int = 0,
    duplicate_uuid: str | None = None,
) -> str:
    """Cập nhật trạng thái 1 trạm và trả về chuỗi JSON telemetry.v4 (hoặc bản tin tiêm lỗi)."""
    stn.rain_flag = rng.random() < 0.15

    # Cập nhật độ ẩm đất VWC trong [0.16, 0.52]
    delta_vwc = rng.uniform(0.005, 0.025) if stn.rain_flag else -rng.uniform(0.001, 0.008)
    stn.vwc = round(min(0.52, max(0.16, stn.vwc + delta_vwc)), 4)

    if mode == "tidal_salinity":
        # Sóng mặn bán nhật triều chu kỳ 12.42 giờ + xung mặn cực đoan vùng HIGH
        phase = (2.0 * math.pi * tidal_hour / SEMIDIURNAL_TIDAL_PERIOD_HOURS) + stn.tidal_phase_rad
        tidal_wave = 0.5 * (1.0 + math.sin(phase))  # [0.0, 1.0]
        if stn.salinity_risk_tier == "HIGH":
            base_ec = 1.2 + 3.6 * tidal_wave + rng.uniform(-0.15, 0.4)
            if rng.random() < max(extreme_ec_prob, 0.25):
                base_ec = max(base_ec, rng.uniform(3.2, 6.8))
        elif stn.salinity_risk_tier == "MODERATE":
            base_ec = 0.6 + 1.8 * tidal_wave + rng.uniform(-0.1, 0.2)
            if tidal_wave > 0.85 and rng.random() < max(extreme_ec_prob, 0.25):
                base_ec = max(base_ec, rng.uniform(3.1, 4.8))
        else:
            base_ec = 0.25 + 0.75 * tidal_wave + rng.uniform(-0.05, 0.1)
        stn.ec_w = round(max(0.1, min(8.0, base_ec)), 3)
    else:
        # Kịch bản xâm nhập mặn EC_w chuẩn & cực đoan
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
    effective_late_prob = max(late_prob, 0.35) if mode == "late_events" else late_prob
    if rng.random() < effective_late_prob:
        event_time = now_utc - timedelta(seconds=rng.randint(10, 90))

    payload = _build_valid_payload(stn=stn, event_time=event_time)

    if mode == "boundary_faults":
        # Tiêm xen kẽ bản tin lỗi (tỷ lệ mặc định 50% nếu invalid_prob == 0)
        fault_rate = invalid_prob if invalid_prob > 0.0 else 0.5
        if rng.random() < fault_rate:
            return _inject_fault_payload(
                payload=payload,
                now_utc=now_utc,
                fault_idx=fault_idx,
                duplicate_uuid=duplicate_uuid,
            )
    elif invalid_prob > 0.0 and rng.random() < invalid_prob:
        return _inject_fault_payload(
            payload=payload,
            now_utc=now_utc,
            fault_idx=fault_idx,
            duplicate_uuid=duplicate_uuid,
        )

    return json.dumps(payload, separators=(",", ":"))


def _create_kafka_producer(bootstrap_servers: str, is_burst: bool):
    from confluent_kafka import Producer

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "linger.ms": 20 if is_burst else 10,
        "batch.size": 65536 if is_burst else 16384,
        "queue.buffering.max.messages": 200000 if is_burst else 100000,
    }
    return Producer(conf)


def _produce_with_backpressure(producer, topic: str, key: bytes, value: bytes) -> None:
    while True:
        try:
            producer.produce(topic=topic, key=key, value=value)
            return
        except BufferError:
            producer.poll(0.05)


def run_simulation(
    stations_path: Path = DEFAULT_STATIONS_PATH,
    rate: float = 50.0,
    duration_sec: float = 2.0,
    dry_run: bool = True,
    output_path: Path | None = None,
    bootstrap_servers: str = "localhost:9092",
    topic: str = "sensor_data",
    extreme_ec_prob: float = 0.08,
    late_prob: float = 0.05,
    invalid_prob: float = 0.0,
    seed: int = 42,
    mode: str = "standard",
    total_messages: int | None = None,
    sim_hours: float = 24.0,
    gap_hours: float = 96.0,
    rollover_date_utc7: str | None = None,
) -> int:
    """Chạy simulator phát bản tin theo `--mode` và `--rate` / `--total-messages`."""
    if mode not in VALID_MODES:
        raise ValueError(f"Unsupported mode '{mode}'. Expected one of {VALID_MODES}.")
    if rate <= 0 or duration_sec <= 0:
        raise ValueError("rate and duration_sec must be positive.")

    states = load_station_states(stations_path=stations_path, seed=seed)
    rng = random.Random(seed)
    total_target = total_messages if total_messages is not None else max(1, round(rate * duration_sec))
    if total_target <= 0:
        raise ValueError("total_messages must be positive.")

    is_burst = mode == "burst"
    use_pacing = (not is_burst) and rate < 1000.0
    interval = 1.0 / rate

    producer = None
    if not dry_run:
        producer = _create_kafka_producer(bootstrap_servers=bootstrap_servers, is_burst=is_burst)

    anchor_utc = datetime.now(UTC)
    if mode == "silence_gap_96h":
        pre_gap_base = anchor_utc - timedelta(hours=gap_hours)
    else:
        pre_gap_base = anchor_utc

    rollover_midnight_utc7: datetime | None = None
    if mode == "utc7_rollover":
        if rollover_date_utc7 is not None:
            parsed_day = datetime.strptime(rollover_date_utc7.strip(), "%Y-%m-%d").date()
            rollover_midnight_utc7 = datetime(
                parsed_day.year, parsed_day.month, parsed_day.day, 0, 0, 0, tzinfo=VN_TZ
            )
        else:
            now_vn = anchor_utc.astimezone(VN_TZ)
            rollover_midnight_utc7 = datetime(
                now_vn.year, now_vn.month, now_vn.day, 0, 0, 0, tzinfo=VN_TZ
            )

    sent = 0
    fault_idx = 0
    last_valid_uuid: str | None = None
    conflict_base_payload: dict | None = None
    start_mono = time.monotonic()

    try:
        with ExitStack() as stack:
            out_file = None
            if dry_run and output_path is not None:
                Path(output_path).parent.mkdir(parents=True, exist_ok=True)
                out_file = stack.enter_context(
                    Path(output_path).open("w", encoding="utf-8", newline="\n")
                )

            for i in range(total_target):
                stn = states[i % len(states)]

                if mode == "silence_gap_96h":
                    half = total_target // 2
                    if i < half:
                        now_utc = pre_gap_base + timedelta(seconds=i)
                    else:
                        now_utc = pre_gap_base + timedelta(hours=gap_hours, seconds=(i - half))
                elif mode == "utc7_rollover" and rollover_midnight_utc7 is not None:
                    half = max(1, total_target // 2)
                    if i < half:
                        dt_vn = rollover_midnight_utc7 - timedelta(seconds=5) + timedelta(seconds=i % 5)
                    else:
                        dt_vn = (
                            rollover_midnight_utc7
                            + timedelta(seconds=5)
                            + timedelta(seconds=(i - half) % 30)
                        )
                    now_utc = dt_vn.astimezone(UTC)
                else:
                    now_utc = datetime.now(UTC)

                tidal_hour = (sim_hours * i / max(1, total_target - 1)) if mode == "tidal_salinity" else 0.0

                if mode == "utc7_rollover":
                    if (i % len(states)) == 0 or (i % 5) == 0:
                        stn.vwc = 0.16
                        stn.ec_w = 0.8
                        stn.rain_flag = False
                        payload = _build_valid_payload(stn=stn, event_time=now_utc)
                        msg = json.dumps(payload, separators=(",", ":"))
                    else:
                        msg = step_station_telemetry(
                            stn=stn,
                            rng=rng,
                            now_utc=now_utc,
                            extreme_ec_prob=extreme_ec_prob,
                            late_prob=0.0,
                            invalid_prob=0.0,
                            mode="standard",
                            tidal_hour=tidal_hour,
                            fault_idx=fault_idx,
                            duplicate_uuid=last_valid_uuid,
                        )
                        fault_idx += 1
                elif mode == "sensor_conflicts":
                    if i % 2 == 0 or conflict_base_payload is None:
                        base_ec = round(rng.uniform(0.3, 1.4), 3)
                        base_vwc = round(rng.uniform(0.24, 0.36), 4)
                        stn.ec_w = base_ec
                        stn.vwc = base_vwc
                        stn.rain_flag = False
                        conflict_base_payload = _build_valid_payload(stn=stn, event_time=now_utc)
                        msg = json.dumps(conflict_base_payload, separators=(",", ":"))
                    else:
                        alt_payload = dict(conflict_base_payload)
                        alt_payload["EC_w"] = round(min(2.8, float(conflict_base_payload["EC_w"]) + 0.45), 3)
                        alt_payload["VWC"] = round(max(0.16, float(conflict_base_payload["VWC"]) - 0.05), 4)
                        msg = json.dumps(alt_payload, separators=(",", ":"))
                        stn = next((s for s in states if s.station_id == alt_payload["station_id"]), stn)
                        conflict_base_payload = None
                elif mode == "boundary_faults" and i > 0 and i % 15 == 0 and last_valid_uuid is not None:
                    # Tiêm bản tin hợp lệ trùng event_uuid để test idempotency P3
                    dup_payload = _build_valid_payload(stn=stn, event_time=now_utc, event_uuid=last_valid_uuid)
                    msg = json.dumps(dup_payload, separators=(",", ":"))
                else:
                    msg = step_station_telemetry(
                        stn=stn,
                        rng=rng,
                        now_utc=now_utc,
                        extreme_ec_prob=extreme_ec_prob,
                        late_prob=late_prob,
                        invalid_prob=invalid_prob,
                        mode=mode,
                        tidal_hour=tidal_hour,
                        fault_idx=fault_idx,
                        duplicate_uuid=last_valid_uuid,
                    )
                    fault_idx += 1

                # Lưu lại một UUID hợp lệ gần nhất để hỗ trợ test duplicate UUID
                if msg.startswith("{") and '"event_uuid":"' in msg:
                    try:
                        parsed_uuid = json.loads(msg).get("event_uuid")
                        if parsed_uuid and parsed_uuid != "not-a-valid-uuid":
                            last_valid_uuid = parsed_uuid
                    except json.JSONDecodeError:
                        pass

                if dry_run:
                    if out_file is not None:
                        out_file.write(msg + "\n")
                    else:
                        sys.stdout.write(msg + "\n")
                else:
                    _produce_with_backpressure(
                        producer=producer,
                        topic=topic,
                        key=stn.station_id.encode("utf-8"),
                        value=msg.encode("utf-8"),
                    )
                    poll_step = 500 if is_burst else 50
                    if (i + 1) % poll_step == 0:
                        producer.poll(0)

                sent += 1
                if use_pacing:
                    next_due = start_mono + (i + 1) * interval
                    sleep_sec = next_due - time.monotonic()
                    if sleep_sec > 0:
                        time.sleep(sleep_sec)
    finally:
        if producer is not None:
            producer.flush(timeout=30.0)

    return sent


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="V4.0 IoT Telemetry Simulator (500 Stations)")
    parser.add_argument("--stations", type=Path, default=DEFAULT_STATIONS_PATH)
    parser.add_argument("--mode", type=str, default="standard", choices=VALID_MODES)
    parser.add_argument("--rate", type=float, default=50.0, help="Messages per second (default: 50)")
    parser.add_argument("--duration", type=float, default=10.0, help="Duration in seconds (default: 10)")
    parser.add_argument("--total-messages", type=int, default=None, help="Explicit total message count")
    parser.add_argument("--sim-hours", type=float, default=24.0, help="Virtual tidal hours for tidal_salinity mode")
    parser.add_argument("--gap-hours", type=float, default=96.0, help="Silence gap hours for silence_gap_96h mode")
    parser.add_argument(
        "--rollover-date",
        type=str,
        default=None,
        help="Target UTC+7 calendar date YYYY-MM-DD for utc7_rollover mode",
    )
    parser.add_argument("--dry-run", action="store_true", help="Write JSONL without Kafka")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSONL output file for --dry-run")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--topic", type=str, default="sensor_data")
    parser.add_argument("--extreme-ec-prob", type=float, default=0.08)
    parser.add_argument("--late-prob", type=float, default=0.05)
    parser.add_argument("--invalid-prob", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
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
        mode=args.mode,
        total_messages=args.total_messages,
        sim_hours=args.sim_hours,
        gap_hours=args.gap_hours,
        rollover_date_utc7=args.rollover_date,
    )
    print(f"Simulator finished: {sent} messages emitted (mode={args.mode}, dry_run={args.dry_run}).", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
