from __future__ import annotations

import json
import os
import time
from typing import Any

import pika
import requests

API_URL = os.getenv("API_URL", "http://app:8080")
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
KIBANA_URL = os.getenv("KIBANA_URL", "http://kibana:5601")
RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_USER = os.getenv("RABBITMQ_USER", "logflow")
RABBIT_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "logflow_local_only_change_me")


def wait_for(label: str, check, timeout: int = 120):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                print(f"PASS: {label}", flush=True)
                return value
        except Exception as exc:
            last_error = exc
        time.sleep(2)
    raise AssertionError(f"Timed out waiting for {label}; last error: {last_error}")


def queue_info(queue: str) -> dict[str, Any]:
    response = requests.get(
        f"http://{RABBIT_HOST}:15672/api/queues/%2F/{queue}",
        auth=(RABBIT_USER, RABBIT_PASSWORD),
        timeout=5,
    )
    response.raise_for_status()
    return response.json()


def publish_raw(body: bytes) -> None:
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASSWORD)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBIT_HOST,
            credentials=credentials,
            heartbeat=30,
            blocked_connection_timeout=10,
        )
    )
    channel = connection.channel()
    channel.confirm_delivery()
    channel.basic_publish(
        exchange="logflow.events",
        routing_key="app.test",
        body=body,
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        mandatory=True,
    )
    connection.close()


def count_events(query: dict[str, Any]) -> int:
    response = requests.get(
        f"{ES_URL}/logflow-logs-*/_count",
        json={"query": query},
        timeout=8,
    )
    if response.status_code == 404:
        return 0
    response.raise_for_status()
    return int(response.json()["count"])


def main() -> None:
    wait_for(
        "Order API and PostgreSQL are ready",
        lambda: requests.get(f"{API_URL}/health", timeout=3).json().get("database") == "ok",
    )

    created = requests.post(
        f"{API_URL}/api/orders",
        json={
            "customer_ref": "demo-customer-01",
            "item": "mechanical-keyboard",
            "quantity": 2,
            "unit_price": 89.50,
        },
        timeout=10,
    )
    created.raise_for_status()
    order_id = created.json()["order_id"]
    print("PASS: database-backed order creation", flush=True)

    paid = requests.post(
        f"{API_URL}/api/orders/{order_id}/pay",
        json={"payment_method": "card"},
        timeout=10,
    )
    paid.raise_for_status()
    assert paid.json()["status"] == "PAID"
    print("PASS: order payment workflow", flush=True)

    pending = requests.post(
        f"{API_URL}/api/orders",
        json={
            "customer_ref": "demo-customer-02",
            "item": "usb-c-hub",
            "quantity": 1,
            "unit_price": 39.90,
        },
        timeout=10,
    )
    pending.raise_for_status()
    cancel_id = pending.json()["order_id"]
    cancelled = requests.post(f"{API_URL}/api/orders/{cancel_id}/cancel", timeout=10)
    cancelled.raise_for_status()
    assert cancelled.json()["status"] == "CANCELLED"
    print("PASS: order cancellation workflow", flush=True)

    declined = requests.post(
        f"{API_URL}/api/orders",
        json={
            "customer_ref": "demo-customer-03",
            "item": "wireless-mouse",
            "quantity": 1,
            "unit_price": 24.90,
        },
        timeout=10,
    )
    declined.raise_for_status()
    declined_id = declined.json()["order_id"]
    failed_payment = requests.post(
        f"{API_URL}/api/orders/{declined_id}/pay",
        json={"payment_method": "card", "simulate_decline": True},
        timeout=10,
    )
    assert failed_payment.status_code == 402
    print("PASS: controlled payment decline generated an application warning", flush=True)

    wait_for(
        "valid application events indexed in Elasticsearch",
        lambda: count_events({"match": {"event_type": "order.created"}}) >= 3
        and count_events({"match": {"event_type": "payment.succeeded"}}) >= 1,
        timeout=120,
    )

    baseline = int(queue_info("logs.dlq").get("messages_ready", 0))

    # Check each invalid-message path independently. This makes failures
    # easier to diagnose and avoids racing two deliveries against the DLQ TTL.
    publish_raw(b'{"timestamp":"2026-12-17T00:00:00Z","service":')
    wait_for(
        "malformed JSON routed to the DLQ",
        lambda: int(queue_info("logs.dlq").get("messages_ready", 0)) >= baseline + 1,
        timeout=60,
    )

    publish_raw(
        json.dumps(
            {
                "timestamp": "2026-12-17T00:00:00Z",
                "service": "test-producer",
                "level": "ERROR",
                "message": "missing event_type",
            }
        ).encode()
    )
    wait_for(
        "schema-invalid JSON routed to the DLQ",
        lambda: int(queue_info("logs.dlq").get("messages_ready", 0)) >= baseline + 2,
        timeout=60,
    )

    wait_for(
        "Kibana data view exists",
        lambda: any(
            item.get("id") == "logflow-logs-view"
            for item in requests.get(
                f"{KIBANA_URL}/api/data_views",
                headers={"kbn-xsrf": "true"},
                timeout=5,
            ).json().get("data_view", [])
        ),
        timeout=60,
    )
    for object_type, object_id in [
        ("dashboard", "logflow-overview"),
        ("search", "logflow-all-events"),
    ]:
        response = requests.get(
            f"{KIBANA_URL}/api/saved_objects/{object_type}/{object_id}",
            headers={"kbn-xsrf": "true"},
            timeout=5,
        )
        response.raise_for_status()
    print("PASS: Kibana saved search and operations dashboard exist", flush=True)


if __name__ == "__main__":
    main()
