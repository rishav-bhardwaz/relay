import { describe, expect, test } from "bun:test";
import { type ConsumeMiddleware, Consumer } from "../src/consumer.ts";
import { type Envelope, encodeEnvelope } from "../src/envelope.ts";
import { EventValidationError, isPermanent, UnknownEventError } from "../src/errors.ts";
import { uuidv7 } from "../src/ids.ts";
import { MemoryInbox, memoryTransaction } from "../src/testing.ts";
import { OrderPaid, UserSignedUp } from "./fixtures.ts";

function message(
  payload: unknown = { orderId: "o-1", amountPaise: 100 },
  type = OrderPaid.type,
): Envelope {
  return {
    id: uuidv7(),
    type,
    key: "o-1",
    payload,
    headers: {},
    occurredAt: new Date().toISOString(),
  };
}

function setup(
  options: { unknownEvents?: "reject" | "ignore"; middleware?: ConsumeMiddleware[] } = {},
) {
  const inbox = new MemoryInbox();
  const effects: string[] = [];
  const consumer = new Consumer({
    name: "billing",
    inbox,
    transaction: memoryTransaction,
    ...options,
  }).on(OrderPaid, (payload) => {
    effects.push(payload.orderId);
  });
  return { consumer, inbox, effects };
}

describe("Consumer", () => {
  test("processes a message once, however often it is delivered", async () => {
    const { consumer, effects } = setup();
    const m = message();
    expect(await consumer.handle(m)).toBe("processed");
    expect(await consumer.handle(m)).toBe("duplicate");
    expect(await consumer.handle(encodeEnvelope(m))).toBe("duplicate");
    expect(effects).toEqual(["o-1"]);
  });

  test("a failing handler leaves no inbox row, so redelivery runs it again", async () => {
    const inbox = new MemoryInbox();
    let calls = 0;
    const consumer = new Consumer({ name: "billing", inbox, transaction: memoryTransaction }).on(
      OrderPaid,
      () => {
        calls += 1;
        if (calls === 1) throw new Error("smtp timeout");
      },
    );
    const m = message();
    await expect(consumer.handle(m)).rejects.toThrow("smtp timeout");
    expect(await consumer.handle(m)).toBe("processed");
    expect(calls).toBe(2);
  });

  test("handlers get a typed payload and the transaction", async () => {
    const inbox = new MemoryInbox();
    const consumer = new Consumer({ name: "billing", inbox, transaction: memoryTransaction }).on(
      OrderPaid,
      (payload, { tx, envelope, consumer: name }) => {
        const paise: number = payload.amountPaise;
        expect(paise).toBe(100);
        expect(tx).toBeDefined();
        expect(envelope.type).toBe("order.paid@v1");
        expect(name).toBe("billing");
      },
    );
    await consumer.handle(message());
  });

  test("an invalid payload is a permanent error", async () => {
    const { consumer } = setup();
    const error = await consumer.handle(message({ orderId: 1 })).catch((e) => e);
    expect(error).toBeInstanceOf(EventValidationError);
    expect(isPermanent(error)).toBe(true);
  });

  test("unknown types are rejected by default, ignored on request", async () => {
    const unknown = message({ userId: "u-1" }, UserSignedUp.type);
    const error = await setup()
      .consumer.handle(unknown)
      .catch((e) => e);
    expect(error).toBeInstanceOf(UnknownEventError);
    expect(isPermanent(error)).toBe(true);
    expect(await setup({ unknownEvents: "ignore" }).consumer.handle(unknown)).toBe("ignored");
  });

  test("different consumers each process the same message", async () => {
    const inbox = new MemoryInbox();
    const make = (name: string) =>
      new Consumer({ name, inbox, transaction: memoryTransaction }).on(OrderPaid, () => {});
    const m = message();
    expect(await make("billing").handle(m)).toBe("processed");
    expect(await make("analytics").handle(m)).toBe("processed");
  });

  test("a concurrent delivery waits; if the first rolls back, the second runs", async () => {
    const inbox = new MemoryInbox();
    let calls = 0;
    const consumer = new Consumer({ name: "billing", inbox, transaction: memoryTransaction }).on(
      OrderPaid,
      async () => {
        calls += 1;
        await Bun.sleep(5);
        if (calls === 1) throw new Error("first attempt fails");
      },
    );
    const m = message();
    const outcomes = await Promise.allSettled([consumer.handle(m), consumer.handle(m)]);
    expect(outcomes.map((o) => o.status)).toEqual(["rejected", "fulfilled"]);
    expect(calls).toBe(2);
  });

  test("concurrent deliveries of one message process it once", async () => {
    const { consumer, effects } = setup();
    const m = message();
    const outcomes = await Promise.all([
      consumer.handle(m),
      consumer.handle(m),
      consumer.handle(m),
    ]);
    expect(outcomes.sort()).toEqual(["duplicate", "duplicate", "processed"]);
    expect(effects).toEqual(["o-1"]);
  });

  test("middleware wraps processing, outermost first", async () => {
    const order: string[] = [];
    const tag =
      (name: string): ConsumeMiddleware =>
      async (_envelope, next) => {
        order.push(`${name}>`);
        const outcome = await next();
        order.push(`<${name}:${outcome}`);
        return outcome;
      };
    const { consumer } = setup({ middleware: [tag("trace"), tag("log")] });
    await consumer.handle(message());
    expect(order).toEqual(["trace>", "log>", "<log:processed", "<trace:processed"]);
  });

  test("registering a type twice is a bug", () => {
    expect(() => setup().consumer.on(OrderPaid, () => {})).toThrow("already handles");
  });

  test("lists the types it handles", () => {
    expect(setup().consumer.types).toEqual(["order.paid@v1"]);
  });
});
