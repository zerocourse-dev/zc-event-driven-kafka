# frozen_string_literal: true

require "json"

# Provided — the shared event contract. You do not need to edit this file,
# but your producer and consumer both depend on its shape.
#
# An order event is a versioned envelope:
#   { "event_id"    => "<uuid, unique per event>",
#     "event_type"  => "order.created" | "order.paid" | "order.shipped" | "order.cancelled",
#     "event_version" => 1,
#     "order_id"    => "<string, the partition key>",
#     "occurred_at" => "<iso8601>",
#     "payload"     => { "amount_cents" => Integer (for order.created), ... } }
module OrderEvent
  TYPES = %w[order.created order.paid order.shipped order.cancelled].freeze
  NOTIFYING_TYPES = %w[order.paid order.shipped].freeze

  module_function

  # Serialize a validated event hash to JSON bytes for Kafka.
  def encode(event)
    raise ArgumentError, invalid_reason(event) unless valid?(event)

    JSON.generate(event)
  end

  # Parse raw bytes into an event hash. Raises JSON::ParserError on garbage
  # (the consumer treats that as a poison message).
  def decode(bytes)
    JSON.parse(bytes)
  end

  def valid?(event)
    invalid_reason(event).nil?
  end

  def invalid_reason(event)
    return "not a hash" unless event.is_a?(Hash)
    return "missing event_id" if blank?(event["event_id"])
    return "unknown event_type" unless TYPES.include?(event["event_type"])
    return "missing order_id" if blank?(event["order_id"])
    return "missing occurred_at" if blank?(event["occurred_at"])
    if event["event_type"] == "order.created"
      amount = event.dig("payload", "amount_cents")
      return "order.created needs a positive integer amount_cents" unless amount.is_a?(Integer) && amount.positive?
    end
    nil
  end

  def blank?(value)
    value.nil? || (value.respond_to?(:empty?) && value.empty?)
  end
end
