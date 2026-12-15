"""
Mekong Precision Agriculture - Machine A (Sensor / Edge Node)
Transport Abstraction Layer

Architectural Invariant:
- Eliminates reliance on heavy external broker mocks in self-tests.
- TelemetryTransport: Abstract contract for message delivery.
- MqttTransport: Production client for Machine B MQTT broker via paho-mqtt.
- InMemoryTransport: High-speed, thread-safe in-memory queue for deterministic
  offline unit testing, benchmarking, and fault-injection.
"""

import time
import logging
import threading
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional
from collections import deque

logger = logging.getLogger("edge_transport")


class TelemetryTransport(ABC):
    """Abstract Base Class for Edge Message Delivery."""

    @abstractmethod
    def connect(self) -> bool:
        """Establishes transport connection."""
        pass

    @abstractmethod
    def disconnect(self) -> None:
        """Tears down transport connection."""
        pass

    @abstractmethod
    def publish(self, topic: str, payload: str, qos: int = 1) -> bool:
        """Publishes a serialized payload to the given topic. Returns True if accepted."""
        pass

    @abstractmethod
    def is_connected(self) -> bool:
        """Returns True if the transport is ready to transmit."""
        pass

    @abstractmethod
    def get_metrics(self) -> Dict[str, Any]:
        """Returns delivery telemetry metrics."""
        pass


class InMemoryTransport(TelemetryTransport):
    """
    High-speed, thread-safe In-Memory Transport for testing and benchmark.
    Stores messages in a thread-safe ring buffer and simulates network events.
    """

    def __init__(self, max_retained_messages: int = 10000):
        self._connected = False
        self._lock = threading.Lock()
        self.published_messages = deque(maxlen=max_retained_messages)
        self.total_published = 0
        self.total_failed = 0
        self.topics_published: Dict[str, int] = {}
        self.connect_time: Optional[float] = None
        self.disconnect_time: Optional[float] = None

    def connect(self) -> bool:
        with self._lock:
            self._connected = True
            self.connect_time = time.monotonic()
            return True

    def disconnect(self) -> None:
        with self._lock:
            self._connected = False
            self.disconnect_time = time.monotonic()

    def simulate_disconnect(self):
        """Fault-injection hook for tests."""
        with self._lock:
            self._connected = False

    def simulate_reconnect(self):
        """Fault-injection recovery hook."""
        with self._lock:
            self._connected = True

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    def publish(self, topic: str, payload: str, qos: int = 1) -> bool:
        with self._lock:
            if not self._connected:
                self.total_failed += 1
                return False
            self.published_messages.append((topic, payload, qos, time.monotonic()))
            self.total_published += 1
            self.topics_published[topic] = self.topics_published.get(topic, 0) + 1
            return True

    def get_metrics(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "type": "IN_MEMORY",
                "connected": self._connected,
                "total_published": self.total_published,
                "total_failed": self.total_failed,
                "retained_count": len(self.published_messages),
                "topics": dict(self.topics_published)
            }

    def clear(self):
        with self._lock:
            self.published_messages.clear()
            self.total_published = 0
            self.total_failed = 0
            self.topics_published.clear()


class MqttTransport(TelemetryTransport):
    """
    Production Paho-MQTT Client Transport with automatic reconnect,
    exponential backoff, and non-blocking background network loop.
    """

    def __init__(
        self,
        broker_host: str = "localhost",
        broker_port: int = 1883,
        client_id: str = "EDGE-A01",
        keepalive_seconds: int = 60,
        reconnect_min_backoff_s: float = 0.5,
        reconnect_max_backoff_s: float = 15.0
    ):
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.client_id = client_id
        self.keepalive_seconds = keepalive_seconds
        self.reconnect_min_backoff_s = reconnect_min_backoff_s
        self.reconnect_max_backoff_s = reconnect_max_backoff_s

        self._connected = False
        self._lock = threading.Lock()
        self.total_published = 0
        self.total_failed = 0
        self.reconnect_count = 0
        self.client = None

    def _on_connect(self, client, userdata, flags, rc):
        with self._lock:
            if rc == 0:
                self._connected = True
                logger.info(f"Connected to MQTT broker {self.broker_host}:{self.broker_port} successfully.")
            else:
                self._connected = False
                logger.warning(f"MQTT connection refused with result code {rc}")

    def _on_disconnect(self, client, userdata, rc):
        with self._lock:
            self._connected = False
            self.reconnect_count += 1
            if rc != 0:
                logger.warning(f"Unexpected MQTT disconnect (rc={rc}). Backoff reconnect triggered.")

    def connect(self) -> bool:
        try:
            import paho.mqtt.client as mqtt

            # Compatibility across paho-mqtt v1 and v2
            try:
                self.client = mqtt.Client(
                    client_id=self.client_id,
                    clean_session=True,
                    callback_api_version=mqtt.CallbackAPIVersion.VERSION2
                )
            except AttributeError:
                self.client = mqtt.Client(client_id=self.client_id, clean_session=True)

            self.client.on_connect = self._on_connect
            self.client.on_disconnect = self._on_disconnect
            self.client.reconnect_delay_set(
                min_delay=int(self.reconnect_min_backoff_s),
                max_delay=int(self.reconnect_max_backoff_s)
            )

            logger.info(f"Initiating connection to MQTT broker {self.broker_host}:{self.broker_port}...")
            self.client.connect_async(self.broker_host, self.broker_port, self.keepalive_seconds)
            self.client.loop_start()

            # Wait briefly for connection handshake
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.is_connected():
                    return True
                time.sleep(0.05)

            logger.info(f"MQTT connect in-progress (async broker handshake). Connected: {self.is_connected()}")
            return self.is_connected()
        except Exception as exc:
            logger.error(f"Failed to initialize MQTT client: {exc}")
            with self._lock:
                self._connected = False
            return False

    def disconnect(self) -> None:
        with self._lock:
            self._connected = False
        if self.client:
            try:
                self.client.loop_stop()
                self.client.disconnect()
            except Exception:
                pass

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    def publish(self, topic: str, payload: str, qos: int = 1) -> bool:
        if not self.is_connected() or not self.client:
            with self._lock:
                self.total_failed += 1
            return False

        try:
            info = self.client.publish(topic, payload, qos=qos)
            if info.rc == 0:
                with self._lock:
                    self.total_published += 1
                return True
            else:
                with self._lock:
                    self.total_failed += 1
                return False
        except Exception as exc:
            logger.error(f"Error publishing to {topic}: {exc}")
            with self._lock:
                self.total_failed += 1
            return False

    def get_metrics(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "type": "PAHO_MQTT",
                "connected": self._connected,
                "broker": f"{self.broker_host}:{self.broker_port}",
                "total_published": self.total_published,
                "total_failed": self.total_failed,
                "reconnect_count": self.reconnect_count
            }
