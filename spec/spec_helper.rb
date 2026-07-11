# frozen_string_literal: true

require_relative "../lib/order_event"
require_relative "../lib/order_producer"
require_relative "../lib/order_consumer"
require_relative "../lib/analytics_projection"
require_relative "../lib/notifier"
require_relative "../lib/dead_letter"
require_relative "../lib/idempotency_store"

RSpec.configure do |config|
  config.expect_with :rspec do |expectations|
    expectations.include_chain_clauses_in_custom_matcher_descriptions = true
  end
  config.mock_with :rspec do |mocks|
    mocks.verify_partial_doubles = true
  end
  config.shared_context_metadata_behavior = :apply_to_host_groups
  config.order = :defined
end
