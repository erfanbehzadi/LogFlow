# LogFlow

![CI](https://github.com/erfanbehzadi/LogFlow/actions/workflows/ci.yml/badge.svg?branch=main)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4.4.2-FF6600?logo=rabbitmq&logoColor=white)
![Vector](https://img.shields.io/badge/Vector-0.64.0-6A4C93)
![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)

**Quick navigation:** [Architecture](#architecture) · [Run locally](#run-locally) · [Generate events](#generate-application-activity) · [RabbitMQ and TTL](#rabbitmq-queues-and-ttl) · [Vector routing](#vector-routing) · [Tests](#tests)

**Centralized log ingestion, validation, routing, and search with RabbitMQ, Vector, Elasticsearch, and Kibana.**

LogFlow is a Docker Compose lab that demonstrates an operational logging pipeline. A small order-management API produces structured application events; RabbitMQ buffers them; Vector parses and validates messages; valid events are indexed in Elasticsearch, while malformed or invalid events are routed to a separate RabbitMQ dead-letter queue (DLQ). Kibana is bootstrapped with a data view, saved search, and dashboard.

> This is a learning and portfolio environment. It uses synthetic data and local development credentials. It is not a production deployment blueprint.

## Architecture

```mermaid
flowchart TD
    API["Order API<br/>FastAPI + PostgreSQL"] -->|"JSON events"| EX["RabbitMQ: logflow.events"]
    EX --> MAIN["logs.main<br/>Quorum queue · 5m message TTL"]
    MAIN --> V["Vector<br/>AMQP source · VRL parse/validate"]
    V -->|"Valid events"| ES["Elasticsearch<br/>logflow-logs-*"]
    V -->|"Parse/validation failures"| DLX["RabbitMQ: logflow.dlx"]
    DLX --> DLQ["logs.dlq<br/>Quorum queue · configurable TTL"]
    ES --> K["Kibana<br/>Data view + saved search + dashboard"]
```

### Message flow

1. The API writes order data to PostgreSQL and emits structured JSON events to RabbitMQ.
2. RabbitMQ stores events in the durable `logs.main` quorum queue. Messages that remain there longer than the configured TTL are dead-lettered to `logs.dlq`.
3. Vector consumes messages directly from RabbitMQ using its AMQP source. It parses JSON and checks the required event fields.
4. Valid events are sent to Elasticsearch. Parse or validation failures are published to the separate DLQ exchange and queue; they are not routed back to the main queue.
5. Kibana is initialized with a dedicated `logflow-logs-*` data view, a saved Discover search, and a dashboard that opens the saved search.

## Components

| Component | Purpose |
|---|---|
| FastAPI order API | A small, realistic source of application activity and structured logs |
| PostgreSQL | Stores demo orders and their state |
| RabbitMQ | Durable event queue, dead-letter exchange, and DLQ |
| Vector | Parses, validates, and routes messages; replaces Logstash |
| Elasticsearch | Stores searchable log events |
| Kibana | Data view, saved search, dashboard, and investigation UI |
| GitHub Actions | Validates configuration and runs end-to-end pipeline tests |

## Requirements

- Docker Engine with the Compose plugin
- At least 4 GB RAM available to Docker (6 GB recommended)
- On Linux, set Elasticsearch's required virtual memory map count:

```bash
sudo sysctl -w vm.max_map_count=262144
```

To persist this Linux setting, add `vm.max_map_count=262144` to a file under `/etc/sysctl.d/` and reload with `sudo sysctl --system`.

## Run locally

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Open the local interfaces:

| Service | URL | Local demo credentials |
|---|---|---|
| Order API / Swagger | http://localhost:8080/docs | No login |
| RabbitMQ Management | http://localhost:15672 | Values in `.env` |
| Elasticsearch | http://localhost:9200 | No login in this isolated demo |
| Kibana | http://localhost:5601 | No login in this isolated demo |
| Vector API | http://localhost:8686/health | No login |

The Kibana bootstrap service creates the data view and saved objects automatically. Open **Analytics → Dashboard → LogFlow - Operations Overview**, or use the saved search **LogFlow - All Events** in Discover.

## Generate application activity

Create an order:

```bash
curl -sS -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_ref":"demo-customer-01","item":"mechanical-keyboard","quantity":2,"unit_price":89.50}'
```

Copy the returned `order_id`, then pay for it:

```bash
curl -sS -X POST http://localhost:8080/api/orders/ORDER_ID/pay \
  -H 'Content-Type: application/json' \
  -d '{"payment_method":"card"}'
```

Other useful endpoints:

- `GET /health` — application and database health
- `GET /api/orders/{order_id}` — retrieve an order
- `POST /api/orders/{order_id}/cancel` — cancel a pending order
- `POST /api/orders/{order_id}/pay` — simulate payment; set `"simulate_decline": true` to generate a controlled payment failure

The API emits JSON events containing a timestamp, service, level, event type, request ID, and contextual fields. No real customer, company, or infrastructure data is used.

## RabbitMQ queues and TTL

RabbitMQ topology is declared by `scripts/init_rabbitmq.py`:

- `logflow.events`: topic exchange for application events.
- `logs.main`: durable quorum queue bound to `app.#`; queue-level message TTL defaults to **300,000 ms (5 minutes)**.
- `logflow.dlx`: direct dead-letter exchange.
- `logs.dlq`: durable quorum queue bound to `logs.invalid` (Vector parse/validation failures) and `logs.expired` (messages that expire in the main queue). DLQ message TTL defaults to **3,600,000 ms (1 hour)**.

TTL values can be changed in `.env`. RabbitMQ's queue-level message TTL expires messages that have not been consumed in time. DLQ TTL is a retention limit: expired DLQ messages are removed by RabbitMQ; deletion may occur shortly after the TTL boundary.

## Vector routing

The Vector configuration is in `vector/vector.yaml`.

- AMQP source reads raw message bodies from `logs.main`.
- VRL parses JSON and validates required fields (`timestamp`, `service`, `level`, `event_type`, and `message`).
- Valid events go to Elasticsearch.
- Invalid JSON or missing required fields go to the `logflow.dlx` exchange with routing key `logs.invalid`, which delivers them to `logs.dlq`.
- Elasticsearch and the DLQ sink use disk buffers so temporary destination unavailability applies backpressure instead of intentionally dropping events.

**Delivery-semantics note:** Vector's AMQP source and sink are currently documented as Beta, and the source does not provide Vector end-to-end acknowledgements. This lab demonstrates the direct RabbitMQ → Vector flow requested, plus destination buffering and explicit error routing; it does not claim a lossless, exactly-once pipeline under every crash or network-partition scenario. Review the upstream component documentation before using this pattern for production-critical logs.

## Tests

GitHub Actions runs the same Docker Compose stack and checks:

1. Compose configuration validity and Vector configuration validity.
2. API readiness and database-backed order creation/payment/cancellation.
3. Successful event delivery from RabbitMQ through Vector into Elasticsearch.
4. Malformed JSON routing from Vector to the DLQ.
5. Main-queue TTL expiry and dead-letter routing while Vector is paused.
6. DLQ retention TTL expiry.
7. Kibana data view, saved search, and dashboard creation.

The workflow uses shorter TTL values to keep the expiry tests practical. Local defaults remain five minutes for the main queue and one hour for the DLQ.

Run the unit tests:

```bash
docker compose exec app pytest -q
```

Stop the stack:

```bash
docker compose down
```

Remove containers and all persisted demo data:

```bash
docker compose down -v
```

## Repository layout

```text
.
├── .github/workflows/ci.yml
├── app/
│   ├── main.py
│   └── log_publisher.py
├── scripts/
│   ├── init_rabbitmq.py
│   ├── setup_kibana.py
│   ├── smoke_test.py
│   ├── test_queue_ttl.py
│   └── test_dlq_ttl.py
├── tests/
│   └── test_event_schema.py
├── vector/
│   └── vector.yaml
├── .env.example
├── compose.yaml
├── Dockerfile
└── requirements.txt
```

## Versioned components

- RabbitMQ: 4.4.2 Management
- Vector: 0.64.0
- Elasticsearch: 9.5.8
- Kibana: 9.5.8
- PostgreSQL: 17

Versions are pinned to make the demo repeatable. Update them deliberately and validate the pipeline after upgrades.

## References

- [Vector AMQP source](https://vector.dev/docs/reference/configuration/sources/amqp/)
- [Vector AMQP sink](https://vector.dev/docs/reference/configuration/sinks/amqp/)
- [Vector Remap Language transform](https://vector.dev/docs/reference/configuration/transforms/remap/)
- [Vector Elasticsearch sink](https://vector.dev/docs/reference/configuration/sinks/elasticsearch/)
- [RabbitMQ Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx)
- [RabbitMQ TTL](https://www.rabbitmq.com/docs/ttl)
- [Elasticsearch Docker deployment](https://www.elastic.co/docs/deploy-manage/deploy/self-managed/install-elasticsearch-docker-basic)
