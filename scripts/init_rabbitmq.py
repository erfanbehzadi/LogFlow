from __future__ import annotations

import os
import time

import pika

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
USER = os.getenv("RABBITMQ_USER", "logflow")
PASSWORD = os.getenv("RABBITMQ_PASSWORD", "logflow_local_only_change_me")
MAIN_TTL_MS = int(os.getenv("MAIN_QUEUE_TTL_MS", "300000"))
DLQ_TTL_MS = int(os.getenv("DLQ_TTL_MS", "3600000"))


def main() -> None:
    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(
        host=HOST,
        port=5672,
        virtual_host="/",
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=10,
    )
    last_error = None

    for attempt in range(30):
        try:
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            channel.exchange_declare("logflow.events", exchange_type="topic", durable=True)
            channel.exchange_declare("logflow.dlx", exchange_type="direct", durable=True)

            channel.queue_declare(
                "logs.main",
                durable=True,
                arguments={
                    "x-queue-type": "quorum",
                    "x-message-ttl": MAIN_TTL_MS,
                    "x-dead-letter-exchange": "logflow.dlx",
                    "x-dead-letter-routing-key": "logs.expired",
                    "x-dead-letter-strategy": "at-least-once",
                    "x-overflow": "reject-publish",
                },
            )
            channel.queue_bind("logs.main", "logflow.events", routing_key="app.#")

            channel.queue_declare(
                "logs.dlq",
                durable=True,
                arguments={
                    "x-queue-type": "quorum",
                    "x-message-ttl": DLQ_TTL_MS,
                },
            )
            channel.queue_bind("logs.dlq", "logflow.dlx", routing_key="logs.invalid")
            channel.queue_bind("logs.dlq", "logflow.dlx", routing_key="logs.expired")
            channel.close()
            connection.close()

            print(
                f"RabbitMQ topology ready: logs.main TTL={MAIN_TTL_MS}ms; "
                f"logs.dlq TTL={DLQ_TTL_MS}ms",
                flush=True,
            )
            return
        except Exception as exc:
            last_error = exc
            print(f"RabbitMQ setup attempt {attempt + 1}/30 failed: {exc}", flush=True)
            time.sleep(2)

    raise RuntimeError(f"Could not declare RabbitMQ topology: {last_error}")


if __name__ == "__main__":
    main()
