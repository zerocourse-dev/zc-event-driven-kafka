# frozen_string_literal: true

require_relative "order_event"

# Fires a side-effect (email/push in production) when an order is paid or
# shipped. The sink is injected (a fake in tests) so no real notification
# is sent. Deduplicated by event_id: a redelivered order.paid event must
# not notify twice.
#
# The sink is any object responding to #call(event) — e.g. a lambda that
# appends to an array in tests.
class Notifier
  NOTIFYING_TYPES = OrderEvent::NOTIFYING_TYPES

  # @param sink something responding to #call(event)
  def initialize(sink)
    @sink = sink
    @notified = {}
  end

  # If the event is a notifying type (order.paid / order.shipped) and has
  # not already triggered a notification for this event_id, call the sink.
  # Returns true if a notification was sent, false otherwise (wrong type or
  # duplicate).
  def handle(_event)
    raise NotImplementedError, "Notifier#handle"
  end
end
