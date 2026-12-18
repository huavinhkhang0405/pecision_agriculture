"""Pure-Python irrigation state machine core (no PySpark dependency).

Implements deterministic event ordering by
(raw_event_time, kafka_partition, kafka_offset), late-event protection,
k_on/k_off debouncing with hysteresis, 72-hour sliding-window EC_w
accumulation via a 72-slot ring buffer, and UTC+7 forecast loading without
negative caching of UNKNOWN results.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    VN_TZ: Any = ZoneInfo("Asia/Ho_Chi_Minh")
except ZoneInfoNotFoundError:
    VN_TZ = timezone(timedelta(hours=7))

UTC_PLUS_7 = VN_TZ
RING_SIZE_HOURS = 72
MAX_DT_CAP_SECONDS = 60.0


def parse_utc_timestamp(value: datetime | str) -> datetime:
    """Parse an ISO-8601 timestamp or datetime and normalize to UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def load_forecast_utc7(
    event_time_utc: datetime | str,
    forecast_dir: str | Path,
    cache: dict[Any, Any],
) -> dict[str, Any] | None:
    """Load forecast JSON for the UTC+7 calendar date without negative-caching misses."""
    dt_utc = parse_utc_timestamp(event_time_utc)
    date_utc7 = dt_utc.astimezone(VN_TZ).strftime("%Y-%m-%d")

    forecast_path = Path(forecast_dir) / f"date={date_utc7}.json"
    try:
        stat_result = forecast_path.stat()
    except OSError:
        return None

    cache_key = (date_utc7, stat_result.st_mtime_ns)
    if cache_key in cache:
        return cache[cache_key]

    try:
        with open(forecast_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None

    if not isinstance(payload, dict) or "cells" not in payload:
        return None

    stale_keys = [
        k for k in cache if isinstance(k, tuple) and len(k) == 2 and k[0] == date_utc7
    ]
    for old_key in stale_keys:
        del cache[old_key]

    cache[cache_key] = payload
    cache[date_utc7] = payload
    return payload


@dataclass
class StationState:
    """Serializable per-station state for Q1 stateful streaming."""

    station_id: str
    current_command: str = "OFF"
    k_on_count: int = 0
    k_off_count: int = 0
    last_event_time_epoch: float | None = None
    last_kafka_offset: int = -1
    last_kafka_partition: int | None = None
    ring_ec_sec: list[float] = field(default_factory=lambda: [0.0] * RING_SIZE_HOURS)
    ring_dt_sec: list[float] = field(default_factory=lambda: [0.0] * RING_SIZE_HOURS)
    ec_e_72h: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize state to a JSON-compatible dictionary."""
        return {
            "station_id": self.station_id,
            "current_command": self.current_command,
            "k_on_count": self.k_on_count,
            "k_off_count": self.k_off_count,
            "last_event_time_epoch": self.last_event_time_epoch,
            "last_kafka_offset": self.last_kafka_offset,
            "last_kafka_partition": self.last_kafka_partition,
            "ring_ec_sec": list(self.ring_ec_sec),
            "ring_dt_sec": list(self.ring_dt_sec),
            "ec_e_72h": self.ec_e_72h,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StationState:
        """Restore state from a serialized dictionary."""
        return cls(
            station_id=str(data["station_id"]),
            current_command=str(data.get("current_command", "OFF")),
            k_on_count=int(data.get("k_on_count", 0)),
            k_off_count=int(data.get("k_off_count", 0)),
            last_event_time_epoch=data.get("last_event_time_epoch"),
            last_kafka_offset=int(data.get("last_kafka_offset", -1)),
            last_kafka_partition=(
                int(data["last_kafka_partition"])
                if data.get("last_kafka_partition") is not None
                else None
            ),
            ring_ec_sec=list(data.get("ring_ec_sec", [0.0] * RING_SIZE_HOURS)),
            ring_dt_sec=list(data.get("ring_dt_sec", [0.0] * RING_SIZE_HOURS)),
            ec_e_72h=float(data.get("ec_e_72h", 0.0)),
        )


@dataclass
class DecisionOutput:
    """Output decision emitted for each processed telemetry event."""

    event_uuid: str
    station_id: str
    cell_id: str
    raw_event_time: str
    kafka_partition: int
    kafka_offset: int
    raw_command: str
    decision_reason: str
    ec_w: float
    ec_e_72h: float
    vwc: float
    rain_flag: bool
    ignored_late: bool
    forecast_status: str
    theta_hat: float | None


def _clear_expired_ring_slots(state: StationState, last_hour: int, curr_hour: int) -> None:
    """Clear ring slots from last_hour+1 through min(curr_hour, last_hour+72) inclusive."""
    if curr_hour <= last_hour:
        return
    end_hour = min(curr_hour, last_hour + RING_SIZE_HOURS)
    for hour in range(last_hour + 1, end_hour + 1):
        slot = hour % RING_SIZE_HOURS
        state.ring_ec_sec[slot] = 0.0
        state.ring_dt_sec[slot] = 0.0


def process_station_event(
    state: StationState,
    event: dict[str, Any],
    *,
    k_on: int = 3,
    k_off: int = 6,
    vwc_emergency: float = 0.18,
    vwc_mad: float = 0.28,
    vwc_fc: float = 0.38,
    vwc_saturation: float = 0.52,
    ec_w_safe_max: float = 1.5,
    ec_w_lockout: float = 3.0,
    ec_e_72h_lockout: float = 3.0,
    target_vwc_max: float = 0.50,
    forecast_dir: str | Path | None = None,
    forecast_cache: dict[Any, Any] | None = None,
) -> DecisionOutput:
    """Process a single telemetry event and update StationState in place."""
    event_uuid = str(event["event_uuid"])
    station_id = str(event["station_id"])
    cell_id = str(event["cell_id"])
    ec_w = float(event["EC_w"])
    vwc = float(event["VWC"])
    rain_flag = bool(event["rain_flag"])
    kafka_partition = int(event.get("kafka_partition", 0))
    kafka_offset = int(event.get("kafka_offset", 0))

    dt_utc = parse_utc_timestamp(event["raw_event_time"])
    curr_epoch = dt_utc.timestamp()

    theta_hat: float | None = None
    forecast_status = "UNKNOWN"
    forecast_moisture_class: str | None = None
    if forecast_dir is not None and forecast_cache is not None:
        forecast_payload = load_forecast_utc7(dt_utc, forecast_dir, forecast_cache)
        if forecast_payload is not None:
            cell_forecast = forecast_payload.get("cells", {}).get(cell_id)
            if isinstance(cell_forecast, dict) and "theta_hat" in cell_forecast:
                theta_hat = float(cell_forecast["theta_hat"])
                forecast_status = "OK"
                raw_class = cell_forecast.get("moisture_class")
                if isinstance(raw_class, str) and raw_class.strip():
                    forecast_moisture_class = raw_class.strip().upper()
                elif theta_hat < vwc_mad:
                    forecast_moisture_class = "DEFICIT"
                elif theta_hat < vwc_fc:
                    forecast_moisture_class = "SUFFICIENT"
                else:
                    forecast_moisture_class = "SURPLUS"

    # Kafka offsets are partition-scoped; include the partition for a stable
    # ordering when station_id is recovered from a keyless Kafka message.
    if state.last_event_time_epoch is not None:
        last_partition = (
            state.last_kafka_partition
            if state.last_kafka_partition is not None
            else kafka_partition
        )
        if (curr_epoch, kafka_partition, kafka_offset) <= (
            state.last_event_time_epoch,
            last_partition,
            state.last_kafka_offset,
        ):
            return DecisionOutput(
                event_uuid=event_uuid,
                station_id=station_id,
                cell_id=cell_id,
                raw_event_time=dt_utc.isoformat(),
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                raw_command=state.current_command,
                decision_reason="IGNORED_LATE_EVENT",
                ec_w=ec_w,
                ec_e_72h=state.ec_e_72h,
                vwc=vwc,
                rain_flag=rain_flag,
                ignored_late=True,
                forecast_status=forecast_status,
                theta_hat=theta_hat,
            )
        dt_seconds = max(0.0, curr_epoch - state.last_event_time_epoch)
    else:
        dt_seconds = 0.0

    curr_hour = int(curr_epoch // 3600)
    if state.last_event_time_epoch is not None:
        last_hour = int(state.last_event_time_epoch // 3600)
        # Clear expired ring slots BEFORE adding min(dt, 60s).
        _clear_expired_ring_slots(state, last_hour, curr_hour)
        dt_capped = min(dt_seconds, MAX_DT_CAP_SECONDS)
    else:
        dt_capped = 0.0

    curr_slot = curr_hour % RING_SIZE_HOURS
    state.ring_dt_sec[curr_slot] += dt_capped
    state.ring_ec_sec[curr_slot] += ec_w * dt_capped

    total_dt = sum(state.ring_dt_sec)
    state.ec_e_72h = (sum(state.ring_ec_sec) / total_dt) if total_dt > 0.0 else ec_w

    state.last_event_time_epoch = curr_epoch
    state.last_kafka_offset = kafka_offset
    state.last_kafka_partition = kafka_partition

    # Evaluate irrigation decision with salinity lockout, emergency override, leaching, and debouncing.
    if ec_w >= ec_w_lockout or state.ec_e_72h >= ec_e_72h_lockout:
        state.current_command = "OFF"
        state.k_on_count = 0
        state.k_off_count = 0
        reason = "SALINITY_LOCKOUT"
    elif vwc < vwc_emergency:
        # Local field authority overrides regional forecast under critical soil dryness.
        state.current_command = "ON"
        state.k_on_count = 0
        state.k_off_count = 0
        if forecast_status == "OK" and forecast_moisture_class in ("SUFFICIENT", "SURPLUS"):
            reason = "EMERGENCY_LOW_VWC_OVERRIDE_FORECAST"
        else:
            reason = "EMERGENCY_LOW_VWC_OVERRIDE"
    elif (
        rain_flag
        and ec_w <= ec_w_safe_max
        and state.ec_e_72h > ec_w_safe_max
        and vwc < target_vwc_max
    ):
        # Controlled salinity leaching when fresh rainwater is available below target_vwc_max.
        state.k_off_count = 0
        if state.current_command == "OFF":
            state.k_on_count += 1
            if state.k_on_count >= k_on:
                state.current_command = "ON"
                state.k_on_count = 0
                reason = "RAIN_LEACHING_ON"
            else:
                reason = "HOLD_OFF_DEBOUNCING_LEACH"
        else:
            reason = "RAIN_LEACHING_HOLD_ON"
    elif rain_flag and ec_w <= ec_w_safe_max and vwc >= vwc_mad:
        state.k_on_count = 0
        if state.current_command == "ON":
            state.k_off_count += 1
            if state.k_off_count >= k_off:
                state.current_command = "OFF"
                state.k_off_count = 0
                reason = "RAIN_DEBOUNCE_OFF"
            else:
                reason = "HOLD_ON_DEBOUNCING_OFF"
        else:
            reason = "RAIN_HOLD_OFF"
    elif vwc >= vwc_saturation:
        state.k_on_count = 0
        if state.current_command == "ON":
            state.k_off_count += 1
            if state.k_off_count >= k_off:
                state.current_command = "OFF"
                state.k_off_count = 0
                reason = "SATURATION_DEBOUNCE_OFF"
            else:
                reason = "HOLD_ON_DEBOUNCING_OFF"
        else:
            reason = "HOLD_OFF"
    elif state.current_command == "OFF":
        if vwc < vwc_mad:
            state.k_on_count += 1
            state.k_off_count = 0
            if state.k_on_count >= k_on:
                state.current_command = "ON"
                state.k_on_count = 0
                if forecast_dir is not None:
                    if forecast_status == "OK" and forecast_moisture_class in (
                        "SUFFICIENT",
                        "SURPLUS",
                    ):
                        reason = "EMERGENCY_OVERRIDE_FORECAST_ON"
                    elif forecast_status == "OK":
                        reason = "FORECAST_ASSISTED_ON"
                    else:
                        reason = "DEBOUNCE_ON_FORECAST_UNKNOWN"
                else:
                    reason = "DEBOUNCE_ON"
            else:
                reason = "HOLD_OFF_DEBOUNCING_ON"
        else:
            state.k_on_count = 0
            if forecast_dir is not None:
                reason = (
                    "FORECAST_ASSISTED_HOLD_OFF"
                    if forecast_status == "OK"
                    else "HOLD_OFF_FORECAST_UNKNOWN"
                )
            else:
                reason = "HOLD_OFF"
    else:
        if vwc >= vwc_fc:
            state.k_off_count += 1
            state.k_on_count = 0
            if state.k_off_count >= k_off:
                state.current_command = "OFF"
                state.k_off_count = 0
                if forecast_dir is not None:
                    reason = (
                        "FORECAST_ASSISTED_OFF"
                        if forecast_status == "OK"
                        else "DEBOUNCE_OFF_FORECAST_UNKNOWN"
                    )
                else:
                    reason = "DEBOUNCE_OFF"
            else:
                reason = "HOLD_ON_DEBOUNCING_OFF"
        else:
            state.k_off_count = 0
            if forecast_dir is not None:
                reason = (
                    "FORECAST_ASSISTED_HOLD_ON"
                    if forecast_status == "OK"
                    else "HOLD_ON_FORECAST_UNKNOWN"
                )
            else:
                reason = "HOLD_ON"

    return DecisionOutput(
        event_uuid=event_uuid,
        station_id=station_id,
        cell_id=cell_id,
        raw_event_time=dt_utc.isoformat(),
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
        raw_command=state.current_command,
        decision_reason=reason,
        ec_w=ec_w,
        ec_e_72h=state.ec_e_72h,
        vwc=vwc,
        rain_flag=rain_flag,
        ignored_late=False,
        forecast_status=forecast_status,
        theta_hat=theta_hat,
    )


def process_station_batch(
    state: StationState,
    events: Sequence[dict[str, Any]],
    **kwargs: Any,
) -> list[DecisionOutput]:
    """Sort by event time, Kafka partition, and partition-scoped offset before processing."""
    sorted_events = sorted(
        events,
        key=lambda ev: (
            parse_utc_timestamp(ev["raw_event_time"]).timestamp(),
            int(ev.get("kafka_partition", 0)),
            int(ev.get("kafka_offset", 0)),
        ),
    )
    return [process_station_event(state, ev, **kwargs) for ev in sorted_events]
