import { type Meter, metrics } from "@opentelemetry/api";
import type { OutboxStats, OutboxStore, RelayObserver } from "@rishav-bhardwaz/relay-core";

/**
 * A RelayObserver that records OpenTelemetry metrics. Attribute sets stay
 * small and bounded (event type, consumer, outcome) - never ids or keys.
 */
export function otelObserver(
  meter: Meter = metrics.getMeter("@rishav-bhardwaz/relay-otel"),
): RelayObserver {
  const published = meter.createCounter("relay.messages.published", {
    description: "Messages written to the outbox",
  });
  const delivered = meter.createCounter("relay.messages.delivered", {
    description: "Messages accepted by a transport",
  });
  const retried = meter.createCounter("relay.messages.retried", {
    description: "Delivery attempts that failed and were rescheduled",
  });
  const dead = meter.createCounter("relay.messages.dead_lettered", {
    description: "Messages that exhausted their attempts",
  });
  const consumed = meter.createCounter("relay.messages.consumed", {
    description: "Messages handled by a consumer, by outcome",
  });
  const failed = meter.createCounter("relay.messages.consume_failed", {
    description: "Handler failures",
  });
  const age = meter.createHistogram("relay.delivery.age", {
    description: "Publish to confirmed delivery",
    unit: "ms",
  });
  const duration = meter.createHistogram("relay.consume.duration", {
    description: "Handler run time",
    unit: "ms",
  });

  return {
    published: (e) => published.add(1, { "relay.event.type": e.type }),
    publishDeduplicated: (e) =>
      published.add(1, { "relay.event.type": e.type, "relay.deduplicated": true }),
    delivered: (e, attempt, ageMs) => {
      delivered.add(1, { "relay.event.type": e.type, "relay.first_attempt": attempt === 1 });
      age.record(ageMs, { "relay.event.type": e.type });
    },
    retryScheduled: (e) => retried.add(1, { "relay.event.type": e.type }),
    deadLettered: (e) => dead.add(1, { "relay.event.type": e.type }),
    consumed: (e, consumer, ms) => {
      consumed.add(1, {
        "relay.event.type": e.type,
        "relay.consumer": consumer,
        "relay.outcome": "processed",
      });
      duration.record(ms, { "relay.event.type": e.type, "relay.consumer": consumer });
    },
    duplicateSkipped: (e, consumer) =>
      consumed.add(1, {
        "relay.event.type": e.type,
        "relay.consumer": consumer,
        "relay.outcome": "duplicate",
      }),
    consumeFailed: (e, consumer) =>
      failed.add(1, { "relay.event.type": e.type, "relay.consumer": consumer }),
  };
}

/**
 * Observable gauges for the outbox backlog: lag (age of the oldest due
 * message), pending, in flight and dead. Lag is the one to alert on. Stats
 * are cached for `cacheMs` so many collectors do not hammer the database.
 */
export function observeOutbox(
  store: OutboxStore,
  meter: Meter = metrics.getMeter("@rishav-bhardwaz/relay-otel"),
  cacheMs = 10_000,
): void {
  let cached: { at: number; stats: Promise<OutboxStats | null> } | null = null;
  const stats = () => {
    if (!cached || Date.now() - cached.at > cacheMs) {
      cached = { at: Date.now(), stats: store.stats().catch(() => null) };
    }
    return cached.stats;
  };
  const lag = meter.createObservableGauge("relay.outbox.lag", {
    description: "Age of the oldest due message",
    unit: "s",
  });
  const pending = meter.createObservableGauge("relay.outbox.pending");
  const inFlight = meter.createObservableGauge("relay.outbox.in_flight");
  const dead = meter.createObservableGauge("relay.outbox.dead");
  meter.addBatchObservableCallback(
    async (result) => {
      const s = await stats();
      if (!s) return; // no data beats a misleading zero
      result.observe(lag, s.oldestPendingSeconds);
      result.observe(pending, s.pending);
      result.observe(inFlight, s.inFlight);
      result.observe(dead, s.dead);
    },
    [lag, pending, inFlight, dead],
  );
}
