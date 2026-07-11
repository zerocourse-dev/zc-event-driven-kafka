# frozen_string_literal: true

require_relative "order_event"

# Publishes order events to Kafka.
#
# The producer is injected (KafkaClients.producer or a fake), which is what
# makes this unit-testable. Events are keyed by order_id so every event for
# one order lands on the same partition and stays ordered.
#
# Example:
#   producer = OrderProducer.new(KafkaClients.producer, topic: "orders")
#   producer.publish(event)          # validates, then produces keyed by order_id
class OrderProducer
  class InvalidEvent < StandardError; end

  # @param producer the rdkafka producer (or a fake responding to #produce)
  # @param topic [String] the orders topic
  def initialize(producer, topic:)
    @producer = producer
    @topic = topic
  end

  # Validate the event, then produce it to @topic with key = order_id and
  # wait for delivery confirmation. Raises InvalidEvent for a bad event
  # (never publish an invalid event). Returns the delivery report / handle.
  #
  # Hint: OrderEvent.valid?(event) / OrderEvent.encode(event); the rdkafka
  # producer's #produce returns a handle with #wait.
  def publish(_event)
    raise NotImplementedError, "OrderProducer#publish"
  end

  # Publish many events in order, waiting for all deliveries. Returns the
  # count published.
  def publish_all(_events)
    raise NotImplementedError, "OrderProducer#publish_all"
  end
end
