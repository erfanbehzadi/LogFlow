# Inspect and recover dead-lettered events

In the local Compose stack, open RabbitMQ Management at
`http://localhost:15672`, select the `/` virtual host, and open
**Queues and Streams → logs.dlq**. Compare the queue depth with its arrival
rate. A quiet queue can still lose old evidence to retention.

## Determine why an event landed in the DLQ

- **Invalid event.** Vector publishes JSON parse and validation failures to
  `logflow.dlx` with routing key `logs.invalid`. Inspect `parse_error`. An
  `invalid_json` or `json_value_is_not_object` envelope contains a
  `raw_message`. A `missing_required_fields` event includes the fields Vector
  received and its validation annotation.
- **Unconsumed event.** RabbitMQ routes an event left in `logs.main` beyond
  `MAIN_QUEUE_TTL_MS` to `logflow.dlx` with routing key `logs.expired`. The body
  has not passed through Vector. Look for `x-death` with queue `logs.main` and
  reason `expired`. Check Vector's health and Elasticsearch backpressure.

`MAIN_QUEUE_TTL_MS` defaults to 300,000 ms. `DLQ_TTL_MS` defaults to
3,600,000 ms. After the DLQ retention window, RabbitMQ removes the message.
Increasing the TTL cannot recover expired messages.

## Inspect one message

In the queue page, select **Get messages**, choose **Nack message requeue true**,
and request one. The management API offers the same local inspection:

```sh
curl --fail --silent --show-error --user "${RABBITMQ_USER:-logflow}" \
  -H 'Content-Type: application/json' \
  --data '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto","truncate":4096}' \
  http://localhost:15672/api/queues/%2F/logs.dlq/get
```

Enter the local `RABBITMQ_PASSWORD` when curl prompts for it. A requeued message
can be marked redelivered. Avoid repeatedly sampling the head of an active
queue. Save only the sanitized routing key, failure reason, and minimum fields
needed to reproduce the problem. Treat the original body, including
`raw_message`, as potentially sensitive. Redact tokens, customer data, and
internal identifiers before sharing evidence.

## Recover manually

1. Fix the producer or restore the stalled consumer before replay. Copy the
   sanitized event to a local file and reconstruct a valid event with
   `timestamp`, `service`, `level`, `event_type`, and `message`. Publish the
   repaired raw event, without the Vector error envelope or dead-letter headers.
2. Check Elasticsearch for the original stable event or request identifier.
   Review any downstream consumer that could already have recorded the event.
   If the outcome is unknown, investigate before replay because duplicates can
   affect counts and downstream processing.
3. From the RabbitMQ Management page for `logflow.events`, publish one repaired
   event using the appropriate `app.*` routing key. Check Elasticsearch for the
   expected event, and verify that the repaired event did not return to the DLQ.
   Continue in small batches only after this check. Leave the original available
   for investigation until the normal TTL removes it.
