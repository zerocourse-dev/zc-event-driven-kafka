# frozen_string_literal: true

require "json"
require_relative "order_event"

# The dead-letter queue: events that can't be processed (unparseable bytes,
# schema-invalid, or a handler that raised) are published here instead of
# blocking the stream. Wraps the original payload plus the failure reason
# so an operator can inspect and replay.
#
# The producer is injected (KafkaClients.producer or a fake).
class DeadLetter
  # @param producer rdkafka producer (or a fake responding to #produce)
  # @param topic [String] the dead-letter topic
  def initialize(producer, topic:)
    @producer = producer
    @topic = topic
  end

  # Publish a failed message to the DLQ. `raw` is the original bytes (may be
  # unparseable); `reason` is a human-readable failure string. The DLQ
  # record is JSON: { "reason" => ..., "raw" => <original string>,
  # "failed_at" => <iso8601> }. Keyed by the order_id if the raw parses,
  # else a generated key. Waits for delivery. Returns the delivery handle.
  def publish(_raw, _reason, key: nil)
    raise NotImplementedError, "DeadLetter#publish"
  end

  # Parse a drained DLQ record back into its { reason, raw, failed_at } hash.
  def self.parse(bytes)
    JSON.parse(bytes)
  end
end
