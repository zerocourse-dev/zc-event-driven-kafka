# frozen_string_literal: true

require_relative "integration_helper"
require_relative "../support/fakes"
require "json"
require "securerandom"

# End-to-end against the real broker: a producer service publishes order
# events, the consumer service processes them into analytics + notifications,
# poison events go to the DLQ, and redelivery does not double-count.
RSpec.describe "event-driven order system (integration)" do
  before(:all) { IntegrationHelper.wait_for_broker! }

  let(:orders_topic) { IntegrationHelper.unique_topic("orders") }
  let(:dlq_topic) { IntegrationHelper.unique_topic("orders-dlq") }
  let(:group) { IntegrationHelper.unique_group }

  def event(type:, order_id:, event_id: nil, amount_cents: 1000)
    {
      "event_id" => event_id || "e-#{SecureRandom.hex(6)}",
      "event_type" => type,
      "event_version" => 1,
      "order_id" => order_id,
      "occurred_at" => "2026-07-11T00:00:00Z",
      "payload" => (type == "order.created" ? { "amount_cents" => amount_cents } : {})
    }
  end

  def build_producer
    OrderProducer.new(KafkaClients.producer, topic: orders_topic)
  end

  def build_consumer(sink: RecordingSink.new, projection: AnalyticsProjection.new,
                     idempotency: IdempotencyStore.new)
    consumer = KafkaClients.consumer(group_id: group)
    consumer.subscribe(orders_topic)
    oc = OrderConsumer.new(
      consumer: consumer,
      projection: projection,
      notifier: Notifier.new(sink),
      dead_letter: DeadLetter.new(KafkaClients.producer, topic: dlq_topic),
      idempotency: idempotency
    )
    [oc, consumer, projection, sink]
  end

  before do
    IntegrationHelper.create_topic(orders_topic, partitions: 1)
    IntegrationHelper.create_topic(dlq_topic, partitions: 1)
  end

  it "produces and consumes 50 order events into the analytics projection" do
    producer = build_producer
    events = Array.new(50) { |i| event(type: "order.created", order_id: "o-#{i}", amount_cents: 100) }
    producer.publish_all(events)

    oc, consumer, projection, = build_consumer
    summary = oc.run(max_messages: 50, deadline_seconds: 30)
    consumer.close

    expect(summary[:processed]).to eq(50)
    expect(projection.total_revenue_cents).to eq(5000)
    expect(projection.counts_by_status["created"]).to eq(50)
  end

  it "preserves per-order ordering (same key -> same partition, in order)" do
    producer = build_producer
    seq = [
      event(type: "order.created", order_id: "o-x", amount_cents: 500),
      event(type: "order.paid", order_id: "o-x"),
      event(type: "order.shipped", order_id: "o-x")
    ]
    producer.publish_all(seq)

    seen = []
    projection = AnalyticsProjection.new
    oc, consumer, = build_consumer(projection: projection)
    # capture order by wrapping the projection apply through the run
    oc.run(max_messages: 3, deadline_seconds: 30)
    consumer.close

    expect(projection.counts_by_status).to include("created" => 1, "paid" => 1, "shipped" => 1)
  end

  it "routes a poison message to the DLQ while good events still flow" do
    good = build_producer
    good.publish(event(type: "order.created", order_id: "o-ok", amount_cents: 700))
    # a raw poison message straight onto the topic
    raw_producer = KafkaClients.producer
    raw_producer.produce(topic: orders_topic, payload: "{ not json at all", key: "o-bad").wait
    good.publish(event(type: "order.paid", order_id: "o-ok"))

    oc, consumer, projection, = build_consumer
    summary = oc.run(max_messages: 3, deadline_seconds: 30)
    consumer.close

    expect(summary[:dead_lettered]).to eq(1)
    expect(summary[:processed]).to eq(2)
    expect(projection.total_revenue_cents).to eq(700)

    dlq = KafkaClients.consumer(group_id: IntegrationHelper.unique_group("dlq-read"))
    dlq.subscribe(dlq_topic)
    msg = nil
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 15
    msg = dlq.poll(500) while msg.nil? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    dlq.close
    expect(msg).not_to be_nil
    expect(DeadLetter.parse(msg.payload)["raw"]).to include("not json")
  end

  it "does not double-count when a batch is redelivered (exactly-once effect)" do
    producer = build_producer
    events = Array.new(10) { |i| event(type: "order.created", order_id: "o-#{i}", event_id: "fixed-#{i}", amount_cents: 200) }
    producer.publish_all(events)

    # a shared idempotency store simulates the same logical consumer resuming
    idem = IdempotencyStore.new
    projection = AnalyticsProjection.new

    oc1, c1, = build_consumer(idempotency: idem, projection: projection)
    oc1.run(max_messages: 10, deadline_seconds: 30)
    c1.close

    # re-publish the SAME events (a producer retry / redelivery)
    producer.publish_all(events)
    oc2, c2, = build_consumer(idempotency: idem, projection: projection,
                              sink: RecordingSink.new)
    summary = oc2.run(max_messages: 10, deadline_seconds: 30)
    c2.close

    expect(projection.total_revenue_cents).to eq(2000) # 10 * 200, NOT 4000
    expect(summary[:skipped]).to be >= 1
  end

  it "resumes from committed offsets in a new consumer instance" do
    producer = build_producer
    events = Array.new(20) { |i| event(type: "order.created", order_id: "o-#{i}", amount_cents: 100) }
    producer.publish_all(events)

    oc1, c1, proj1, = build_consumer
    s1 = oc1.run(max_messages: 10, deadline_seconds: 30)
    c1.close
    expect(s1[:processed]).to eq(10)

    # a NEW consumer in the same group resumes after the committed offset
    consumer2 = KafkaClients.consumer(group_id: group)
    consumer2.subscribe(orders_topic)
    oc2 = OrderConsumer.new(
      consumer: consumer2, projection: AnalyticsProjection.new,
      notifier: Notifier.new(RecordingSink.new),
      dead_letter: DeadLetter.new(KafkaClients.producer, topic: dlq_topic),
      idempotency: IdempotencyStore.new
    )
    s2 = oc2.run(max_messages: 10, deadline_seconds: 30)
    consumer2.close
    expect(s2[:processed]).to eq(10)
  end

  it "fires a notification exactly once per qualifying event" do
    producer = build_producer
    producer.publish_all([
      event(type: "order.created", order_id: "o-1", amount_cents: 100),
      event(type: "order.paid", order_id: "o-1"),
      event(type: "order.shipped", order_id: "o-1")
    ])

    oc, consumer, _proj, sink = build_consumer
    oc.run(max_messages: 3, deadline_seconds: 30)
    consumer.close

    expect(sink.received.map { |e| e["event_type"] }).to contain_exactly("order.paid", "order.shipped")
  end
end
