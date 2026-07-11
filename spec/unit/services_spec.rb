# frozen_string_literal: true

require "spec_helper"
require_relative "../support/fakes"
require "json"

def order_event(type: "order.created", order_id: "o-1", event_id: nil, amount_cents: 1000)
  {
    "event_id" => event_id || "e-#{SecureRandom.hex(4)}",
    "event_type" => type,
    "event_version" => 1,
    "order_id" => order_id,
    "occurred_at" => "2026-07-11T00:00:00Z",
    "payload" => (type == "order.created" ? { "amount_cents" => amount_cents } : {})
  }
end

require "securerandom"

RSpec.describe "event-driven services (unit)" do
  describe OrderEvent do
    it "accepts a well-formed order.created event" do
      expect(OrderEvent.valid?(order_event)).to be(true)
    end

    it "rejects an unknown event_type" do
      expect(OrderEvent.valid?(order_event(type: "order.exploded"))).to be(false)
    end

    it "rejects order.created without a positive amount_cents" do
      expect(OrderEvent.valid?(order_event(amount_cents: 0))).to be(false)
    end

    it "requires an order_id (the partition key)" do
      e = order_event
      e["order_id"] = ""
      expect(OrderEvent.valid?(e)).to be(false)
    end

    it "round-trips through encode/decode" do
      e = order_event
      expect(OrderEvent.decode(OrderEvent.encode(e))).to eq(e)
    end
  end

  describe IdempotencyStore do
    subject(:store) { described_class.new }

    it "reports an id as unseen until recorded" do
      expect(store.seen?("e-1")).to be(false)
    end

    it "records an id then reports it seen" do
      store.record("e-1")
      expect(store.seen?("e-1")).to be(true)
    end

    it "record returns true the first time and false on a duplicate" do
      expect(store.record("e-1")).to be(true)
      expect(store.record("e-1")).to be(false)
    end
  end

  describe AnalyticsProjection do
    subject(:projection) { described_class.new }

    it "sums revenue from order.created events" do
      projection.apply(order_event(amount_cents: 1500))
      projection.apply(order_event(amount_cents: 2500))
      expect(projection.total_revenue_cents).to eq(4000)
    end

    it "counts events by status" do
      projection.apply(order_event(type: "order.created"))
      projection.apply(order_event(type: "order.paid"))
      projection.apply(order_event(type: "order.paid"))
      expect(projection.counts_by_status).to include("created" => 1, "paid" => 2)
    end

    it "does not double-count a re-applied event_id" do
      e = order_event(amount_cents: 999, event_id: "e-dup")
      expect(projection.apply(e)).to be(true)
      expect(projection.apply(e)).to be(false)
      expect(projection.total_revenue_cents).to eq(999)
      expect(projection.counts_by_status["created"]).to eq(1)
    end
  end

  describe Notifier do
    let(:sink) { RecordingSink.new }
    subject(:notifier) { described_class.new(sink) }

    it "notifies on order.paid" do
      expect(notifier.handle(order_event(type: "order.paid"))).to be(true)
      expect(sink.received.size).to eq(1)
    end

    it "does not notify on order.created" do
      expect(notifier.handle(order_event(type: "order.created"))).to be(false)
      expect(sink.received).to be_empty
    end

    it "does not notify twice for the same event_id" do
      e = order_event(type: "order.shipped", event_id: "e-ship")
      expect(notifier.handle(e)).to be(true)
      expect(notifier.handle(e)).to be(false)
      expect(sink.received.size).to eq(1)
    end
  end

  describe DeadLetter do
    let(:producer) { FakeProducer.new }
    subject(:dlq) { described_class.new(producer, topic: "orders.dlq") }

    it "publishes a failed message wrapping reason and raw payload" do
      dlq.publish("{bad json", "unparseable")
      msg = producer.messages.last
      expect(msg.topic).to eq("orders.dlq")
      record = DeadLetter.parse(msg.payload)
      expect(record["reason"]).to eq("unparseable")
      expect(record["raw"]).to eq("{bad json")
    end
  end

  describe OrderProducer do
    let(:producer) { FakeProducer.new }
    subject(:order_producer) { described_class.new(producer, topic: "orders") }

    it "produces a valid event keyed by order_id" do
      order_producer.publish(order_event(order_id: "o-42"))
      msg = producer.messages.last
      expect(msg.topic).to eq("orders")
      expect(msg.key).to eq("o-42")
      expect(OrderEvent.decode(msg.payload)["order_id"]).to eq("o-42")
    end

    it "refuses to publish an invalid event" do
      expect { order_producer.publish(order_event(type: "bad")) }
        .to raise_error(OrderProducer::InvalidEvent)
      expect(producer.messages).to be_empty
    end
  end

  describe OrderConsumer, "#handle_message (unit)" do
    let(:dlq_producer) { FakeProducer.new }
    let(:sink) { RecordingSink.new }
    let(:projection) { AnalyticsProjection.new }

    def build_consumer
      described_class.new(
        consumer: nil,
        projection: projection,
        notifier: Notifier.new(sink),
        dead_letter: DeadLetter.new(dlq_producer, topic: "orders.dlq"),
        idempotency: IdempotencyStore.new
      )
    end

    it "processes a valid event once and skips its redelivery" do
      c = build_consumer
      raw = OrderEvent.encode(order_event(amount_cents: 500, event_id: "e-1"))
      expect(c.handle_message(raw)).to eq(:processed)
      expect(c.handle_message(raw)).to eq(:skipped)
      expect(projection.total_revenue_cents).to eq(500)
    end

    it "dead-letters unparseable bytes and keeps the stream alive" do
      c = build_consumer
      expect(c.handle_message("{ not json")).to eq(:dead_lettered)
      expect(dlq_producer.messages.size).to eq(1)
    end

    it "dead-letters a schema-invalid event" do
      c = build_consumer
      bad = JSON.generate(order_event(type: "order.exploded"))
      expect(c.handle_message(bad)).to eq(:dead_lettered)
      expect(dlq_producer.messages.size).to eq(1)
    end

    it "fires a notification for a paid order" do
      c = build_consumer
      c.handle_message(OrderEvent.encode(order_event(type: "order.paid")))
      expect(sink.received.size).to eq(1)
    end
  end
end
