from __future__ import annotations

import json
import os
import sys
import threading
from typing import Any

import pika


class RabbitMQLogPublisher:
    """A small persistent RabbitMQ publisher with reconnect-on-next-event behavior."""

    def __init__(self) -> None:
        self.host = os.getenv("RABBITMQ_HOST", "rabbitmq")
        self.username = os.getenv("RABBITMQ_USER", "logflow")
        self.password = os.getenv("RABBITMQ_PASSWORD", "logflow_local_only_change_me")
        self._connection: pika.BlockingConnection | None = None
        self._channel: pika.adapters.blocking_connection.BlockingChannel | None = None
        self._lock = threading.Lock()

    def _connect(self) -> None:
        credentials = pika.PlainCredentials(self.username, self.password)
        parameters = pika.ConnectionParameters(
            host=self.host,
            port=5672,
            virtual_host="/",
            credentials=credentials,
            heartbeat=30,
            blocked_connection_timeout=10,
            connection_attempts=2,
            retry_delay=1,
        )
        self._connection = pika.BlockingConnection(parameters)
        self._channel = self._connection.channel()
        self._channel.confirm_delivery()

    def publish(self, event: dict[str, Any]) -> bool:
        body = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with self._lock:
            try:
                if (
                    self._connection is None
                    or self._channel is None
                    or self._connection.is_closed
                    or self._channel.is_closed
                ):
                    self._connect()

                assert self._channel is not None
                self._channel.basic_publish(
                    exchange="logflow.events",
                    routing_key="app.api",
                    body=body,
                    properties=pika.BasicProperties(
                        content_type="application/json",
                        delivery_mode=2,
                        message_id=event.get("event_id"),
                        timestamp=None,
                    ),
                    mandatory=True,
                )
                return True
            except Exception as exc:  # logging must not make an API request fail
                self._close_unlocked()
                print(
                    json.dumps(
                        {
                            "level": "ERROR",
                            "service": "order-api",
                            "event_type": "log.publish_failed",
                            "message": "Could not publish event to RabbitMQ",
                            "error": str(exc),
                        }
                    ),
                    file=sys.stderr,
                    flush=True,
                )
                return False

    def _close_unlocked(self) -> None:
        try:
            if self._connection is not None and self._connection.is_open:
                self._connection.close()
        except Exception:
            pass
        self._connection = None
        self._channel = None

    def close(self) -> None:
        with self._lock:
            self._close_unlocked()
