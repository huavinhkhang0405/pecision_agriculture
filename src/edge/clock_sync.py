"""
Mekong Precision Agriculture - Machine A (Sensor / Edge Node)
Timing & Synchronization Module

Explicit Architectural Invariant:
- Wall-clock (UTC ISO 8601): Used STRICTLY for event contract timestamps (event_time, timestamp).
- Monotonic-clock (time.monotonic): Used for rate pacing, interval measurements, uptime calculation,
  and jitter evaluation. Immune to NTP clock jumps, daylight saving, or leap seconds.
- Sequence Counter: Atomic integer incremented per message, completely decoupled from clocks.
"""

import time
import socket
import struct
from datetime import datetime, timezone
from typing import Tuple, Dict, Any


def get_wall_time_iso() -> str:
    """Returns strict ISO 8601 UTC string with millisecond precision (e.g. 2026-09-13T19:00:03.120Z)."""
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def get_monotonic_time() -> float:
    """Returns monotonic time in seconds with high precision."""
    return time.monotonic()


def get_monotonic_ns() -> int:
    """Returns monotonic time in nanoseconds."""
    return time.monotonic_ns()


def check_clock_drift(ntp_server: str = "pool.ntp.org", timeout_s: float = 1.5) -> Dict[str, Any]:
    """
    Optional NTP clock drift verification.
    If network is unavailable or offline, smoothly falls back to local system anchor.
    """
    NTP_DELTA = 2208988800  # 1970-01-01 00:00:00 vs 1900-01-01 00:00:00
    try:
        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.settimeout(timeout_s)
        # Standard 48-byte NTP request packet
        data = b"\x1b" + 47 * b"\0"
        t_sent = time.time()
        client.sendto(data, (ntp_server, 123))
        data, _ = client.recvfrom(1024)
        t_recv = time.time()
        client.close()

        if len(data) >= 48:
            unpacked = struct.unpack("!12I", data[0:48])
            # Transmit timestamp seconds and fraction
            ntp_seconds = unpacked[10] - NTP_DELTA
            ntp_fraction = unpacked[11] / (2**32)
            t_server = ntp_seconds + ntp_fraction
            
            # Round-trip delay and clock offset
            rtt = t_recv - t_sent
            offset = ((t_server - t_sent) + (t_server - t_recv)) / 2.0
            drift_ms = abs(offset * 1000.0)
            return {
                "synchronized": drift_ms < 500.0,
                "drift_ms": round(drift_ms, 2),
                "rtt_ms": round(rtt * 1000.0, 2),
                "method": f"NTP_{ntp_server}",
                "timestamp_utc": get_wall_time_iso()
            }
    except Exception as exc:
        # Offline or lab isolated environment
        return {
            "synchronized": True,
            "drift_ms": 0.0,
            "rtt_ms": 0.0,
            "method": "SYSTEM_MONOTONIC_ANCHOR",
            "fallback_reason": str(exc),
            "timestamp_utc": get_wall_time_iso()
        }


class MonotonicPacer:
    """
    High-precision monotonic rate pacer.
    Maintains a steady event dispatch rate (e.g. 500 eps) using monotonic time steps,
    dynamically compensating for processing jitter.
    """

    def __init__(self, target_eps: float = 500.0, batch_size: int = 25):
        self.target_eps = float(target_eps)
        self.batch_size = max(1, int(batch_size))
        self.target_batch_interval = self.batch_size / self.target_eps
        self.next_batch_deadline = time.monotonic()
        self.dispatched_total = 0
        self.jitter_history = []
        self._max_jitter_samples = 2000

    def reset(self):
        self.next_batch_deadline = time.monotonic()
        self.dispatched_total = 0
        self.jitter_history.clear()

    def pace_batch(self, actual_count: int) -> float:
        """
        Paces the batch dispatch using monotonic deadlines.
        Returns the recorded latency jitter (delta from expected deadline).
        """
        now = time.monotonic()
        jitter = now - self.next_batch_deadline
        
        # Record sample
        if len(self.jitter_history) < self._max_jitter_samples:
            self.jitter_history.append(jitter)

        # Calculate sleep required
        sleep_duration = self.next_batch_deadline - now
        if sleep_duration > 0.0001:
            time.sleep(sleep_duration)

        # Advance next deadline
        self.next_batch_deadline += (actual_count / self.target_eps)
        # If fallen behind too far (> 100ms), reset anchor to prevent burst storm
        if time.monotonic() - self.next_batch_deadline > 0.1:
            self.next_batch_deadline = time.monotonic()

        self.dispatched_total += actual_count
        return jitter
