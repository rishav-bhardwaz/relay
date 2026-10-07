import { describe, expect, test } from "bun:test";
import { EventValidationError } from "../src/errors.ts";
import { Outbox } from "../src/outbox.ts";
import { MemoryOutboxStore, memoryTransaction } from "../src/testing.ts";
import { fakeClock, OrderPaid, UserSignedUp } from "./fixtures.ts";

function setup() {
  const clock = fakeClock();
  const store = new MemoryOutboxStore(clock.fn);
  const published: string[] = [];
  const outbox = new Outbox({
    store,
    now: clock.fn,
    headers: () => ({ traceparent: "00-trace-span-01" }),
    observer: { published: (e) => published.push(e.id) },
  });
  return { clock, store, outbox, published };
}

describe("Outbox.publish", () => {
  test("writes a validated envelope with the event's key and ambient headers", async () => {
    const { store, outbox } = setup();
    const { envelope } = await memoryTransaction((tx) =>
      outbox.publish(
        tx,
        OrderPaid,
        { orderId: "o-1", amountPaise: 49_900 },
        { headers: { tenant: "t1" } },
      ),
    );
    expect(envelope).toMatchObject({
      type: "order.paid@v1",
      key: "o-1",
      payload: { orderId: "o-1", amountPaise: 49_900 },
      headers: { traceparent: "00-trace-span-01", tenant: "t1" },
    });
    expect(store.rows).toHaveLength(1);
  });

  test("the message exists only if the transaction commits", async () => {
    const { store, outbox } = setup();
    await expect(
      memoryTransaction(async (tx) => {
        await outbox.publish(tx, UserSignedUp, { userId: "u-1" });
        throw new Error("business write failed");
      }),
    ).rejects.toThrow("business write failed");
    expect(store.rows).toHaveLength(0);
  });

  test("an invalid payload throws before anything is written", async () => {
    const { store, outbox } = setup();
    await expect(
      memoryTransaction((tx) =>
        outbox.publishMany(tx, [
          { event: UserSignedUp, payload: { userId: "u-1" } },
          { event: OrderPaid, payload: { orderId: "o-1", amountPaise: -5 } },
        ]),
      ),
    ).rejects.toBeInstanceOf(EventValidationError);
    expect(store.rows).toHaveLength(0);
  });

  test("a repeated dedupe key is dropped and reported", async () => {
    const { store, outbox, published } = setup();
    const first = await memoryTransaction((tx) =>
      outbox.publish(tx, UserSignedUp, { userId: "u-1" }, { dedupeKey: "signup:u-1" }),
    );
    const second = await memoryTransaction((tx) =>
      outbox.publish(tx, UserSignedUp, { userId: "u-1" }, { dedupeKey: "signup:u-1" }),
    );
    expect([first.deduplicated, second.deduplicated]).toEqual([false, true]);
    expect(store.rows).toHaveLength(1);
    expect(published).toEqual([first.envelope.id]);
  });

  test("delayMs postpones delivery", async () => {
    const { clock, store, outbox } = setup();
    await memoryTransaction((tx) =>
      outbox.publish(tx, UserSignedUp, { userId: "u-1" }, { delayMs: 60_000 }),
    );
    expect(store.rows[0]!.availableAt).toBe(clock.now + 60_000);
  });

  test("an explicit key overrides the event's key, null removes it", async () => {
    const { outbox } = setup();
    const [a, b] = await memoryTransaction((tx) =>
      outbox.publishMany(tx, [
        { event: OrderPaid, payload: { orderId: "o-1", amountPaise: 1 }, key: "customer-9" },
        { event: OrderPaid, payload: { orderId: "o-2", amountPaise: 1 }, key: null },
      ]),
    );
    expect([a!.envelope.key, b!.envelope.key]).toEqual(["customer-9", null]);
  });

  test("publishing nothing writes nothing", async () => {
    const { outbox } = setup();
    expect(await memoryTransaction((tx) => outbox.publishMany(tx, []))).toEqual([]);
  });
});
