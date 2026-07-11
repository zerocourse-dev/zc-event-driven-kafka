# frozen_string_literal: true

require_relative "order_event"

# Folds order events into a running analytics view. Must be idempotent at
# the fold level given the consumer's idempotency guard: applying the same
# event twice must not double-count (the consumer skips seen events, but
# the projection also refuses to apply an event_id it already folded, as a
# second line of defence).
#
# Tracks:
#   total_revenue_cents  — sum of amount_cents across order.created events
#   counts_by_status     — { "created" => n, "paid" => n, "shipped" => n, "cancelled" => n }
class AnalyticsProjection
  def initialize
    @revenue_cents = 0
    @counts = Hash.new(0)
    @applied = {}
  end

  # Apply one event. Returns true if it was applied, false if this event_id
  # was already folded (idempotent no-op). order.created adds its
  # amount_cents to revenue; every event increments its status count (the
  # status is the part of event_type after the dot).
  def apply(_event)
    raise NotImplementedError, "AnalyticsProjection#apply"
  end

  def total_revenue_cents
    @revenue_cents
  end

  def counts_by_status
    @counts.dup
  end
end
