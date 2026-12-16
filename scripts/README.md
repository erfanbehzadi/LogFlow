# Operational notes

## RabbitMQ topology

The one-shot `rabbitmq-init` service runs `scripts/init_rabbitmq.py` before the API and Vector start. It creates:

- Topic exchange `logflow.events`
- Quorum queue `logs.main` with a five-minute default message TTL
- Direct exchange `logflow.dlx`
- Quorum queue `logs.dlq` with a one-hour default retention TTL

Main-queue expiry is dead-lettered by RabbitMQ using the `logs.expired` routing key. Vector parse and validation failures are published to the same DLX using `logs.invalid`.

## Test behavior

The CI workflow overrides TTL values to 10 seconds (main queue) and 25 seconds (DLQ) so expiry behavior can be verified without a five-minute wait. These are test-only overrides; local defaults are unchanged.

- `smoke_test.py` exercises actual API requests and verifies events in Elasticsearch and failures in the DLQ.
- `test_queue_ttl.py` publishes a valid message while Vector is stopped, then verifies RabbitMQ dead-letters it after the main-queue TTL.
- `test_dlq_ttl.py` verifies that a Vector-routed invalid message is eventually removed after the DLQ retention TTL.

## Important delivery note

Vector's current AMQP source is Beta and does not expose Vector end-to-end acknowledgements. Disk buffering is configured for destinations, but this is not an exactly-once or crash-proof design. The pipeline is a demonstrable direct RabbitMQ-to-Vector lab, not a substitute for a formally tested production delivery contract.
