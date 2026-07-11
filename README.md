# Event-Driven Order System (Kafka)

A producer service publishes order events to Kafka; a consumer service
processes them into analytics and notifications, with a dead-letter queue
and an exactly-once *effect* through idempotent processing. You implement
the five services; the tests drive them against a real broker.

## The pieces you build

| File | Responsibility |
|---|---|
| `lib/order_producer.rb` | Validate and publish events, keyed by `order_id` |
| `lib/order_consumer.rb` | Poll, decode, dedupe, project, notify, DLQ, commit-after-success |
| `lib/analytics_projection.rb` | Fold events into revenue + counts (idempotent) |
| `lib/notifier.rb` | Deduplicated side-effect on `order.paid` / `order.shipped` |
| `lib/dead_letter.rb` | Publish failed messages to the DLQ |
| `lib/idempotency_store.rb` | Track processed `event_id`s |

Provided (don't edit): `lib/order_event.rb` (the event contract) and
`lib/kafka_clients.rb` (broker clients from ENV).

## Running the tests

You need Docker and Ruby 4.0.

```bash
docker compose up -d --wait     # start the single-node Kafka broker
bundle install
bundle exec rspec               # unit specs + integration specs against the broker
docker compose down -v          # stop it
```

Unit specs (`spec/unit`) run without the broker using in-memory fakes.
Integration specs (`spec/integration`) talk to the real broker and prove
ordering, the DLQ, offset resume, and the exactly-once effect end to end.

## What "exactly-once effect" means here

Kafka delivers at-least-once — a network hiccup can redeliver a message.
This system stays correct anyway: the consumer commits an offset only
after it has processed the message, and the idempotency store makes a
redelivered `event_id` a no-op, so analytics never double-count. The
redelivery test proves it.

## The written half

Fill in `docs/ARCHITECTURE.md` — the diagram, partitioning rationale,
delivery-guarantee analysis, DLQ strategy, and monitoring plan. The AI
review reads it with your code.
