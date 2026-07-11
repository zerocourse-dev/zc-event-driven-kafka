# frozen_string_literal: true

require "securerandom"
require_relative "../spec_helper"
require_relative "../../lib/kafka_clients"

# Integration specs talk to the real broker from docker-compose.yml:
#   docker compose up -d --wait
module IntegrationHelper
  BROKER_DEADLINE = 60

  module_function

  def unique_topic(prefix = "zced-test")
    "#{prefix}-#{SecureRandom.hex(6)}"
  end

  def unique_group(prefix = "zced-group")
    "#{prefix}-#{SecureRandom.hex(6)}"
  end

  def create_topic(name, partitions: 1)
    admin = KafkaClients.admin
    admin.create_topic(name, partitions, 1).wait(max_wait_timeout_ms: 30_000)
  rescue Rdkafka::RdkafkaError => e
    raise unless e.message.include?("already exists")
  ensure
    admin&.close
  end

  def wait_for_broker!
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + BROKER_DEADLINE
    last_error = nil
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      begin
        create_topic(unique_topic("zced-probe"))
        return true
      rescue StandardError => e
        last_error = e
        sleep 2
      end
    end
    raise "Kafka broker not reachable at #{KafkaClients::BOOTSTRAP} after " \
          "#{BROKER_DEADLINE}s (is `docker compose up -d --wait` running?): #{last_error}"
  end
end
