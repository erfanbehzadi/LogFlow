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
    params = pika.ConnectionParameters(
        host=HOST,
        port=5672,
        virtual_host="/",
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=10,
        connection_attempts=3,
        retry_delay=2,
    )

    last_error: Exception | None = None
    for attempt in range(30):
        try:
            connection = pika.BlockingConnection(params)
            channel = connection.channel()

            channel.exchange_declare(
                exchange="logflow.events",
                exchange_type="topic",
                durable=True,
            )
            channel.exchange_declare(
                exchange="logflow.dlx",
                exchange_type="direct",
                durable=True,
            )

            # Quorum queues provide durable storage. At-least-once dead-lettering
            # is enabled for messages that expire in the main queue.
            channel.queue_declare(
                queue="logs.main",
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
            channel.queue_bind(
                queue="logs.main",
                exchange="logflow.events",
                routing_key="app.#",
            )

            channel.queue_declare(
                queue="logs.dlq",
                durable=True,
                arguments={
                    "x-queue-type": "quorum",
                    "x-message-ttl": DLQ_TTL_MS,
                },
            )
            channel.queue_bind(
                queue="logs.dlq",
                exchange="logflow.dlx",
                routing_key="logs.invalid",
            )
            channel.queue_bind(
                queue="logs.dlq",
                exchange="logflow.dlx",
                routing_key="logs.expired",
            )

            channel.close()
            connection.close()
            print(
                "RabbitMQ topology ready: logs.main TTL=%sms, logs.dlq TTL=%sms"
                % (MAIN_TTL_MS, DLQ_TTL_MS),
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
