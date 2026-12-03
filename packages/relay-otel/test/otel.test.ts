import { beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { context, propagation, SpanKind, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { MeterProvider, MetricReader } from "@opentelemetry/sdk-metrics";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import {
  Consumer,
  combineObservers,
  defineEvent,
  Outbox,
  RelayWorker,
} from "@rishav-bhardwaz/relay-core";
import {
  MemoryInbox,
  MemoryOutboxStore,
  MemoryTransport,
  memoryTransaction,
} from "@rishav-bhardwaz/relay-core/testing";
import { z } from "zod";
import { observeOutbox, otelObserver } from "../src/metrics.ts";
import { otelHeaders, otelMiddleware } from "../src/tracing.ts";

const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }), {
  key: (p) => p.orderId,
});
const spans = new InMemorySpanExporter();

class TestReader extends MetricReader {
  protected async onForceFlush() {}
  protected async onShutdown() {}
}

beforeAll(() => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(
    new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(spans)] }),
  );
});
beforeEach(() => spans.reset());

describe("tracing", () => {
  test("the consumer span continues the publisher's trace through the outbox", async () => {
    const store = new MemoryOutboxStore();
    const transport = new MemoryTransport();
    const outbox = new Outbox({ store, headers: otelHeaders });
    const tracer = trace.getTracer("test");

    const traceId = await tracer.startActiveSpan("POST /orders/:id/pay", async (span) => {
      await memoryTransaction((tx) => outbox.publish(tx, OrderPaid, { orderId: "o-1" }));
      span.end();
      return span.spanContext().traceId;
    });
    await new RelayWorker({ store, transport }).tick();
    expect(transport.sent[0]!.headers.traceparent).toContain(traceId);

    const consumer = new Consumer({
      name: "receipts",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
      middleware: [otelMiddleware()],
    }).on(OrderPaid, async () => {
      tracer.startSpan("send email").end(); // handler work nests under the consumer span
    });
    await consumer.handle(transport.sent[0]!);

    const process = spans.getFinishedSpans().find((s) => s.name === "process order.paid@v1")!;
    const email = spans.getFinishedSpans().find((s) => s.name === "send email")!;
    expect(process.spanContext().traceId).toBe(traceId);
    expect(process.kind).toBe(SpanKind.CONSUMER);
    expect(process.attributes).toMatchObject({
      "messaging.message.id": transport.sent[0]!.id,
      "relay.event.type": "order.paid@v1",
      "relay.event.key": "o-1",
      "relay.outcome": "processed",
    });
    expect(email.parentSpanContext?.spanId).toBe(process.spanContext().spanId);
  });

  test("a failing handler marks the span as an error and still throws", async () => {
    const consumer = new Consumer({
      name: "receipts",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
      middleware: [otelMiddleware()],
    }).on(OrderPaid, () => {
      throw new Error("smtp down");
    });
    const envelope = {
      id: crypto.randomUUID(),
      type: OrderPaid.type,
      key: null,
      payload: { orderId: "o" },
      headers: {},
      occurredAt: new Date().toISOString(),
    };
    await expect(consumer.handle(envelope)).rejects.toThrow("smtp down");
    const [span] = spans.getFinishedSpans();
    expect(span!.status.code).toBe(2);
    expect(span!.events[0]!.name).toBe("exception");
  });

  test("no active trace, no headers", () => {
    expect(otelHeaders()).toEqual({});
  });
});

describe("metrics", () => {
  test("counts the lifecycle and observes outbox lag", async () => {
    const reader = new TestReader();
    const meter = new MeterProvider({ readers: [reader] }).getMeter("test");
    const store = new MemoryOutboxStore();
    const transport = new MemoryTransport();
    const observer = combineObservers(otelObserver(meter));
    const outbox = new Outbox({ store, observer });
    observeOutbox(store, meter, 0);

    await memoryTransaction((tx) =>
      outbox.publishMany(tx, [
        { event: OrderPaid, payload: { orderId: "a" } },
        { event: OrderPaid, payload: { orderId: "b" } },
      ]),
    );
    transport.failWith = (e) => (e.key === "b" ? "503" : null);
    await new RelayWorker({ store, transport, observer }).tick();
    const consumer = new Consumer({
      name: "c",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
      observer,
    }).on(OrderPaid, () => {});
    await consumer.handle(transport.sent[0]!);
    await consumer.handle(transport.sent[0]!);

    const { resourceMetrics } = await reader.collect();
    const all = resourceMetrics.scopeMetrics.flatMap((s) => s.metrics);
    const sum = (name: string, attrs: Record<string, unknown> = {}) =>
      all
        .find((m) => m.descriptor.name === name)
        ?.dataPoints.filter((d) => Object.entries(attrs).every(([k, v]) => d.attributes[k] === v))
        .reduce((n, d) => n + (d.value as number), 0) ?? 0;

    expect(sum("relay.messages.published")).toBe(2);
    expect(sum("relay.messages.delivered")).toBe(1);
    expect(sum("relay.messages.retried")).toBe(1);
    expect(sum("relay.messages.consumed", { "relay.outcome": "processed" })).toBe(1);
    expect(sum("relay.messages.consumed", { "relay.outcome": "duplicate" })).toBe(1);
    expect(sum("relay.outbox.pending")).toBe(1);
    expect(all.find((m) => m.descriptor.name === "relay.delivery.age")).toBeDefined();
  });
});
