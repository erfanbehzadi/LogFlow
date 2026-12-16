from __future__ import annotations

import json
import os
import time
from typing import Any

import pika
import requests

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
USER = os.getenv("RABBITMQ_USER", "logflow")
PASSWORD = os.getenv("RABBITMQ_PASSWORD", "logflow_local_only_change_me")
MAIN_TTL_MS = int(os.getenv("MAIN_QUEUE_TTL_MS", "300000"))


def queue_count() -> int:
    response = requests.get(
        f"http://{HOST}:15672/api/queues/%2F/logs.dlq",
        auth=(USER, PASSWORD),
        timeout=5,
    )
    response.raise_for_status()
    return int(response.json().get("messages_ready", 0))


def publish_expiring_event() -> None:
    credentials = pika.PlainCredentials(USER, PASSWORD)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=HOST, credentials=credentials, heartbeat=30)
    )
    channel = connection.channel()
    channel.confirm_delivery()
    payload: dict[str, Any] = {
        "timestamp": "2026-12-17T00:00:00Z",
        "service": "ttl-test",
        "level": "INFO",
        "event_type": "queue.ttl.test",
        "message": "This valid event must expire while Vector is stopped",
        "test_marker": "main-queue-ttl",
    }
    channel.basic_publish(
        exchange="logflow.events",
        routing_key="app.ttl",
        body=json.dumps(payload).encode(),
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        mandatory=True,
    )
    connection.close()


def main() -> None:
    baseline = queue_count()
    publish_expiring_event()
    timeout = (MAIN_TTL_MS / 1000) + 40
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        count = queue_count()
        if count >= baseline + 1:
            print("PASS: an unconsumed main-queue message expired and reached the DLQ", flush=True)
            return
        time.sleep(2)
    raise AssertionError("Main queue TTL did not dead-letter the message within the expected period")


if __name__ == "__main__":
    main()
