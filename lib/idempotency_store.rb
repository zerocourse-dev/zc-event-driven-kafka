# frozen_string_literal: true

# Tracks which event_ids have already been processed, so a redelivered
# event (Kafka is at-least-once) is applied exactly once. In production
# this would be Redis or a unique DB column; here it is an in-memory set
# behind a small interface so the consumer can depend on the seam.
#
# @seen? must be true only AFTER @record has been called for that id.
class IdempotencyStore
  def initialize
    @seen = {}
  end

  # Has this event_id already been processed?
  def seen?(_event_id)
    raise NotImplementedError, "IdempotencyStore#seen?"
  end

  # Mark an event_id as processed. Returns true if this is the first time
  # (the caller should process), false if it was already recorded (skip).
  # This "check-and-set" must be atomic in spirit: calling record twice for
  # the same id returns true then false.
  def record(_event_id)
    raise NotImplementedError, "IdempotencyStore#record"
  end

  def count
    @seen.size
  end
end
