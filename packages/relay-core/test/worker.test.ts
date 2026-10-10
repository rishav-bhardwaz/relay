import { describe, expect, test } from "bun:test";
import type { Envelope } from "../src/envelope.ts";
import { Outbox } from "../src/outbox.ts";
import type { SendResult, Transport } from "../src/ports.ts";
import { RetryPolicy } from "../src/retry.ts";
import { Router } from "../src/router.ts";
import { MemoryOutboxStore, MemoryTransport, memoryTransaction } from "../src/testing.ts";
import { RelayWorker } from "../src/worker.ts";
import { fakeClock, OrderPaid, UserSignedUp } from "./fixtures.ts";

function setup(options: { transport?: Transport | Router; maxAttempts?: number } = {}) {
  const clock = fakeClock();
  const store = new MemoryOutboxStore(clock.fn);
  const transport = new MemoryTransport();
  const outbox = new Outbox({ store, now: clock.fn });
  const events: string[] = [];
  const worker = new RelayWorker({
    store,
    transport: options.transport ?? transport,
    now: clock.fn,
    retry: new RetryPolicy(
      { maxAttempts: options.maxAttempts ?? 3, baseDelayMs: 1_000 },
      () => 0.5,
    ),
    observer: {
      delivered: (e, attempt) => events.push(`delivered ${e.key ?? e.type} #${attempt}`),
      retryScheduled: (e, attempt, _err, delay) =>
        events.push(`retry ${e.key} #${attempt} in ${delay}`),
      deadLettered: (e, attempt, err) => events.push(`dead ${e.key ?? e.type} #${attempt}: ${err}`),
    },
  });
  const publish = (orderId: string) =>
    memoryTransaction((tx) => outbox.publish(tx, OrderPaid, { orderId, amountPaise: 100 }));
  return { clock, store, transport, worker, publish, events, outbox };
}

describe("RelayWorker.tick", () => {
  test("delivers committed messages and marks them delivered", async () => {
    const { store, transport, worker, publish } = setup();
    await publish("o-1");
    await publish("o-2");
    expect(await worker.tick()).toBe(2);
    expect(transport.sent.map((e) => e.key)).toEqual(["o-1", "o-2"]);
    expect(store.rows.every((r) => r.status === "delivered")).toBe(true);
    expect(await worker.tick()).toBe(0);
  });

  test("one key at a time: the next message waits for the one before it", async () => {
    const { transport, worker, publish } = setup();
    await publish("o-1");
    await publish("o-1");
    await publish("o-2");
    expect(await worker.tick()).toBe(2); // o-1 (first) and o-2
    expect(await worker.tick()).toBe(1); // o-1 (second)
    expect(transport.sent.map((e) => e.key)).toEqual(["o-1", "o-2", "o-1"]);
  });

  test("a failing message is retried with backoff and blocks its key meanwhile", async () => {
    const { clock, transport, worker, publish, events } = setup();
    await publish("o-1");
    await publish("o-1");
    transport.failWith = () => "503 from broker";
    await worker.tick();
    expect(events).toEqual(["retry o-1 #1 in 500"]);
    transport.failWith = null;
    expect(await worker.tick()).toBe(0); // not due yet, and the second o-1 waits behind it
    clock.tick(500);
    expect(await worker.tick()).toBe(1);
    expect(await worker.tick()).toBe(1);
    expect(events.slice(1)).toEqual(["delivered o-1 #2", "delivered o-1 #1"]);
  });

  test("after the last attempt the message is dead and its key moves on", async () => {
    const { clock, transport, worker, publish, events, store } = setup({ maxAttempts: 2 });
    await publish("o-1");
    await publish("o-1");
    transport.failWith = (e) => (e.id === store.rows[0]!.envelope.id ? "still down" : null);
    await worker.tick();
    clock.tick(60_000);
    await worker.tick();
    expect(events).toEqual(
      ["retry o-1 #1 in 500", "dead o-1 #2: still down", "delivered o-1 #1"].slice(0, 2),
    );
    expect(await worker.tick()).toBe(1); // the second o-1 is free now
    expect(store.rows.map((r) => r.status)).toEqual(["dead", "delivered"]);
  });

  test("a permanent failure skips the remaining attempts", async () => {
    const { transport, worker, publish, events } = setup({ maxAttempts: 5 });
    await publish("o-1");
    transport.failWith = () => "permanent: 410 Gone";
    await worker.tick();
    expect(events).toEqual(["dead o-1 #1: permanent: 410 Gone"]);
  });

  test("a transport that throws fails its whole batch, retryably", async () => {
    const exploding: Transport = {
      name: "flaky",
      send: () => Promise.reject(new Error("connection reset")),
    };
    const { worker, publish, events } = setup({ transport: exploding });
    await publish("o-1");
    await worker.tick();
    expect(events).toEqual(["retry o-1 #1 in 500"]);
  });

  test("a message the transport forgot to answer for is retried", async () => {
    const forgetful: Transport = { name: "forgetful", send: async (): Promise<SendResult[]> => [] };
    const { worker, publish, events } = setup({ transport: forgetful });
    await publish("o-1");
    await worker.tick();
    expect(events[0]).toStartWith("retry o-1 #1");
  });

  test("an unroutable message is dead-lettered at once", async () => {
    const router = new Router({ "user.*": new MemoryTransport() });
    const { worker, publish, events } = setup({ transport: router });
    await publish("o-1");
    await worker.tick();
    expect(events).toEqual(["dead o-1 #1: no transport routes order.paid@v1"]);
  });

  test("routes each message to its transport in one tick", async () => {
    const orders = new MemoryTransport("orders");
    const users = new MemoryTransport("users");
    const { worker, publish, outbox } = setup({
      transport: new Router({ "order.*": orders, "user.*": users }),
    });
    await publish("o-1");
    await memoryTransaction((tx) => outbox.publish(tx, UserSignedUp, { userId: "u-1" }));
    await worker.tick();
    expect([orders.sent.length, users.sent.length]).toEqual([1, 1]);
  });

  test("a crashed worker's lease expires and another worker delivers", async () => {
    const { store, transport, publish, clock } = setup();
    await publish("o-1");
    await store.claim("crashed-worker", 10, 30_000); // claims, then dies
    const rescuer = new RelayWorker({ store, transport, now: clock.fn, leaseMs: 30_000 });
    expect(await rescuer.tick()).toBe(0);
    clock.tick(30_001);
    expect(await rescuer.tick()).toBe(1);
    expect(transport.sent).toHaveLength(1);
  });

  test("a worker whose lease was taken over cannot settle the message", async () => {
    const { store, publish } = setup();
    await publish("o-1");
    const [message] = await store.claim("slow", 10, 1);
    store.expireLeases();
    await store.claim("fast", 10, 30_000);
    await store.complete("slow", [message!.envelope.id]);
    expect(store.rows[0]!.status).toBe("pending");
  });
});

describe("RelayWorker.start/stop", () => {
  test("runs until stopped and finishes the batch in hand", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const slow: Transport = {
      name: "slow",
      async send(batch: readonly Envelope[]) {
        await gate;
        return batch.map((e) => ({ id: e.id, ok: true as const }));
      },
    };
    const { worker, publish, store } = setup({ transport: slow });
    await publish("o-1");
    worker.start();
    expect(worker.running).toBe(true);
    await Bun.sleep(10);
    const stopping = worker.stop();
    release();
    await stopping;
    expect(worker.running).toBe(false);
    expect(store.rows[0]!.status).toBe("delivered");
  });

  test("survives a store outage and keeps going", async () => {
    const { store, transport, publish } = setup();
    const errors: string[] = [];
    let broken = true;
    const flaky = Object.create(store) as MemoryOutboxStore;
    flaky.claim = (...args) =>
      broken ? Promise.reject(new Error("db down")) : store.claim(...args);
    const worker = new RelayWorker({
      store: flaky,
      transport,
      idleMs: 5,
      errorBackoffMs: 5,
      observer: { error: (e) => errors.push((e as Error).message) },
    });
    await publish("o-1");
    worker.start();
    await Bun.sleep(20);
    broken = false;
    await Bun.sleep(40);
    await worker.stop();
    expect(errors.length).toBeGreaterThan(0);
    expect(transport.sent).toHaveLength(1);
  });
});
