from __future__ import annotations

import json
import os
import time

import pika
import requests

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
USER = os.getenv("RABBITMQ_USER", "logflow")
PASSWORD = os.getenv("RABBITMQ_PASSWORD", "logflow_local_only_change_me")
DLQ_TTL_MS = int(os.getenv("DLQ_TTL_MS", "3600000"))


def queue_count() -> int:
    response = requests.get(
        f"http://{HOST}:15672/api/queues/%2F/logs.dlq",
        auth=(USER, PASSWORD),
        timeout=5,
    )
    response.raise_for_status()
    return int(response.json().get("messages_ready", 0))


def clear_dlq() -> None:
    response = requests.delete(
        f"http://{HOST}:15672/api/queues/%2F/logs.dlq/contents",
        auth=(USER, PASSWORD),
        timeout=5,
    )
    response.raise_for_status()


def publish_invalid_event() -> None:
    credentials = pika.PlainCredentials(USER, PASSWORD)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=HOST, credentials=credentials, heartbeat=30)
    )
    channel = connection.channel()
    channel.confirm_delivery()
    channel.basic_publish(
        exchange="logflow.events",
        routing_key="app.dlq-ttl",
        body=b'{"not":"valid json"',
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        mandatory=True,
    )
    connection.close()


def main() -> None:
    clear_dlq()
    publish_invalid_event()

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if queue_count() >= 1:
            print("PASS: Vector routed a parse failure into the DLQ", flush=True)
            break
        time.sleep(2)
    else:
        raise AssertionError("Invalid message did not reach the DLQ")

    expire_deadline = time.monotonic() + (DLQ_TTL_MS / 1000) + 40
    while time.monotonic() < expire_deadline:
        if queue_count() == 0:
            print("PASS: DLQ message expired after the configured retention TTL", flush=True)
            return
        time.sleep(2)

    raise AssertionError("DLQ message was not removed after its TTL")


if __name__ == "__main__":
    main()
