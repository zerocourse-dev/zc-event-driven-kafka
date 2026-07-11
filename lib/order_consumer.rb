# frozen_string_literal: true

require_relative "order_event"

# The consumer service. Subscribes to the orders topic as part of a
# consumer group and, for each message:
#   1. decode + validate — a poison message (bad JSON or schema-invalid)
#      goes to the dead-letter queue and is committed (don't reprocess it).
#   2. idempotency guard — if the event_id was already processed, skip it
#      (Kafka redelivers; we apply each event exactly once).
#   3. fold into the analytics projection and fire notifications.
#   4. commit the offset only AFTER processing succeeded (at-least-once).
#
# A handler that raises on a valid event sends the event to the DLQ rather
# than crashing the stream (so one bad event can't wedge the consumer).
#
# Collaborators are injected so the whole thing is testable:
#   consumer         — rdkafka consumer (already subscribed) or a fake
#   projection       — AnalyticsProjection
#   notifier         — Notifier
#   dead_letter      — DeadLetter
#   idempotency      — IdempotencyStore
class OrderConsumer
  def initialize(consumer:, projection:, notifier:, dead_letter:, idempotency:)
    @consumer = consumer
    @projection = projection
    @notifier = notifier
    @dead_letter = dead_letter
    @idempotency = idempotency
    @processed = 0
    @dead_lettered = 0
  end

  attr_reader :processed, :dead_lettered

  # Process one raw message (bytes + metadata). This is the unit-testable
  # core — the run loop just feeds it messages. `raw` is the message value
  # (a String, possibly not valid JSON). Returns :processed, :skipped
  # (duplicate), or :dead_lettered.
  #
  # Order of checks: decode (bad JSON -> DLQ), validate (invalid -> DLQ),
  # idempotency (seen -> skip), then apply projection + notifier inside a
  # rescue that routes handler errors to the DLQ.
  def handle_message(_raw)
    raise NotImplementedError, "OrderConsumer#handle_message"
  end

  # Poll the broker up to `max_messages` times (or until `deadline_seconds`
  # elapses), handling each message and committing after each success.
  # Every poll MUST have a timeout so a stalled broker can't hang forever.
  # Returns a summary hash { processed:, skipped:, dead_lettered: }.
  def run(max_messages:, deadline_seconds: 30)
    raise NotImplementedError, "OrderConsumer#run"
  end
end
