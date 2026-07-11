# Event-Driven Order System — Architecture

<!-- The written deliverable. Fill in each section with the design behind
     YOUR implementation; the AI review reads it alongside your code. -->

## Overview

A Rails-style producer publishes order lifecycle events to a Kafka topic.
A separate consumer service folds those events into an analytics view and
fires notifications, with a dead-letter queue for anything it can't
process. Draw the box-and-arrow diagram (producer → topic → consumer →
{analytics, notifier, DLQ}) and describe the flow.

<!-- TODO: your diagram + narrative -->

## Topics and partitioning

Explain why order events are keyed by `order_id` (per-order ordering via
partition affinity), how many partitions you'd run in production, and the
trade-off between ordering and parallelism.

<!-- TODO -->

## Delivery guarantees

Kafka gives at-least-once. Explain how this system reaches an
exactly-once *effect*: manual commit only after successful processing,
plus the idempotency store keyed on `event_id` so a redelivery is a
no-op. Note where the guarantee would break (a crash between side-effect
and commit) and how you'd tighten it (transactional outbox, idempotent
sinks).

<!-- TODO -->

## Dead-letter queue

Describe what goes to the DLQ (unparseable bytes, schema-invalid events,
handler exceptions), the record shape, and how an operator would inspect
and replay it.

<!-- TODO -->

## Monitoring

Which signals you'd watch: consumer lag, DLQ rate, processing latency,
and per-status event throughput — and the alert thresholds you'd set.

<!-- TODO -->
