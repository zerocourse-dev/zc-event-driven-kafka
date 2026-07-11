# frozen_string_literal: true

require "rdkafka"

# Provided plumbing — you do not need to edit this file.
#
# Builds rdkafka clients from ENV so your services, the specs, and CI agree
# on where the broker lives. The services you implement take these clients
# as constructor arguments, which is what makes them unit-testable with the
# in-memory fakes in spec/support/fakes.rb.
module KafkaClients
  BOOTSTRAP = ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

  module_function

  def producer(extra = {})
    Rdkafka::Config.new({
      "bootstrap.servers": BOOTSTRAP,
      "message.timeout.ms": 15_000
    }.merge(extra)).producer
  end

  # Auto-commit is OFF: committing only AFTER successful processing is the
  # whole point of at-least-once delivery.
  def consumer(group_id:, extra: {})
    Rdkafka::Config.new({
      "bootstrap.servers": BOOTSTRAP,
      "group.id": group_id,
      "auto.offset.reset": "earliest",
      "enable.auto.commit": false,
      "session.timeout.ms": 6_000
    }.merge(extra)).consumer
  end

  def admin
    Rdkafka::Config.new({ "bootstrap.servers": BOOTSTRAP }).admin
  end
end
