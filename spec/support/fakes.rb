# frozen_string_literal: true

# In-memory fakes so the unit specs run without a broker. A FakeProducer
# records everything produced; a FakeHandle mimics rdkafka's delivery
# handle (#wait returns self).
class FakeHandle
  def wait(*) = self
end

class FakeProducer
  Message = Struct.new(:topic, :payload, :key, keyword_init: true)

  def produce(topic:, payload:, key: nil, **)
    messages << Message.new(topic: topic, payload: payload, key: key)
    FakeHandle.new
  end

  def messages
    @messages ||= []
  end
end

# A notification sink that records the events it was called with.
class RecordingSink
  def call(event) = received << event
  def received = @received ||= []
end
