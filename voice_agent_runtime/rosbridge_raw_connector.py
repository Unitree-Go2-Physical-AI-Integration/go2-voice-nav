"""Raw rosbridge topic connector."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

import roslibpy


def _normalize_ros_type(type_name: str) -> str:
    normalized = type_name.strip()
    normalized = normalized.replace("/msg/", "/")
    normalized = normalized.replace("/srv/", "/")
    return normalized


class RosbridgeRawConnector:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9090,
        connect_timeout_s: float = 5.0,
    ) -> None:
        self._host = host
        self._port = int(port)
        self._connect_timeout_s = max(1.0, float(connect_timeout_s))
        self._ros = roslibpy.Ros(host=self._host, port=self._port)

        self._lock = threading.Lock()
        self._publishers: dict[tuple[str, str], roslibpy.Topic] = {}
        self._advertised: set[tuple[str, str]] = set()
        self._subscriptions: list[roslibpy.Topic] = []
        self._shutdown = False

    @property
    def is_connected(self) -> bool:
        return bool(self._ros.is_connected)

    def _ensure_connected(self) -> None:
        if self._shutdown:
            raise RuntimeError("Connector is shutdown.")
        if self._ros.is_connected:
            return

        self._ros.run(timeout=self._connect_timeout_s)
        deadline = time.time() + self._connect_timeout_s
        while time.time() < deadline:
            if self._ros.is_connected:
                return
            time.sleep(0.05)

        raise TimeoutError(
            "Timed out connecting to rosbridge "
            f"at {self._host}:{self._port}"
        )

    def connect(self) -> None:
        self._ensure_connected()

    def _get_or_create_publisher(
        self, topic_name: str, topic_type: str
    ) -> roslibpy.Topic:
        key = (topic_name, topic_type)
        with self._lock:
            publisher = self._publishers.get(key)
            if publisher is None:
                publisher = roslibpy.Topic(self._ros, topic_name, topic_type)
                self._publishers[key] = publisher
            if key not in self._advertised:
                publisher.advertise()
                self._advertised.add(key)
            return publisher

    def register_callback(
        self,
        topic_name: str,
        topic_type: str,
        callback: Callable[[dict[str, Any]], None],
    ) -> None:
        self._ensure_connected()
        normalized = _normalize_ros_type(topic_type)
        topic = roslibpy.Topic(self._ros, topic_name, normalized)

        def _on_message(payload: dict[str, Any]) -> None:
            try:
                callback(payload)
            except Exception:
                logging.exception("Error in raw callback for topic %s", topic_name)

        topic.subscribe(_on_message)
        self._subscriptions.append(topic)

    def send_message(
        self,
        topic_name: str,
        topic_type: str,
        payload: dict[str, Any],
    ) -> None:
        self._ensure_connected()
        normalized = _normalize_ros_type(topic_type)
        publisher = self._get_or_create_publisher(topic_name, normalized)
        publisher.publish(roslibpy.Message(payload))

    def shutdown(self) -> None:
        with self._lock:
            self._shutdown = True
            for topic in self._subscriptions:
                try:
                    topic.unsubscribe()
                except Exception:
                    pass
            self._subscriptions.clear()

            for key, topic in self._publishers.items():
                if key in self._advertised:
                    try:
                        topic.unadvertise()
                    except Exception:
                        pass

            self._publishers.clear()
            self._advertised.clear()

        if self._ros.is_connected:
            self._ros.terminate()
