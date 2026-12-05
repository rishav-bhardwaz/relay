import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { decodeEnvelope, type Envelope, encodeEnvelope } from "../src/envelope.ts";
import { createUuidv7, uuidv7Time } from "../src/ids.ts";
import { Outbox } from "../src/outbox.ts";
import { RetryPolicy } from "../src/retry.ts";
import { MemoryOutboxStore, MemoryTransport, memoryTransaction } from "../src/testing.ts";
import { RelayWorker } from "../src/worker.ts";
import { fakeClock, OrderPaid } from "./fixtures.ts";

const json = fc.jsonValue().filter((v) => v !== undefined);
const envelopeArb: fc.Arbitrary<Envelope> = fc.record({
  id: fc.uuid({ version: 7 }),
  type: fc.constantFrom("order.paid@v1", "user.signed_up@v2", "a.b.c@v10"),
  key: fc.option(fc.string({ minLength: 1, maxLength: 40 }), { nil: null }),
  payload: json,
  headers: fc.dictionary(fc.string({ minLength: 1, maxLength: 20 }), fc.string({ maxLength: 60 })),
  occurredAt: fc
    .date({ min: new Date("2000-01-01"), max: new Date("2100-01-01"), noInvalidDate: true })
    .map((d) => d.toISOString()),
});

describe("properties", () => {
  test("envelopes survive encode/decode unchanged", () => {
    fc.assert(
      fc.property(envelopeArb, (e) => {
        expect(decodeEnvelope(encodeEnvelope(e))).toEqual(JSON.parse(JSON.stringify(e)));
      }),
    );
  });

  test("uuidv7 ids sort in creation order whatever the clock does", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 0, max: 2 ** 40 }), { minLength: 2, maxLength: 300 }),
        (clock) => {
          const next = createUuidv7();
          const ids = clock.map((ms) => next(ms));
          expect([...ids].sort()).toEqual(ids);
          expect(new Set(ids).size).toBe(ids.length);
        },
      ),
    );
  });

  test("uuidv7 encodes its timestamp when the clock moves forward", () => {
    fc.assert(
      fc.property(fc.integer({ min: 0, max: 2 ** 47 }), (ms) => {
        expect(uuidv7Time(createUuidv7()(ms)).getTime()).toBe(ms);
      }),
    );
  });

  test("retry delays stay within the full-jitter envelope and stop at maxAttempts", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 30 }),
        fc.integer({ min: 1, max: 10_000 }),
        fc.integer({ min: 1, max: 3_600_000 }),
        fc.double({ min: 0, max: 0.999_999, noNaN: true }),
        (maxAttempts, baseDelayMs, maxDelayMs, r) => {
          const policy = new RetryPolicy({ maxAttempts, baseDelayMs, maxDelayMs }, () => r);
          for (let attempt = 1; attempt < maxAttempts; attempt++) {
            const delay = policy.delayAfter(attempt)!;
            expect(delay).toBeGreaterThanOrEqual(0);
            expect(delay).toBeLessThanOrEqual(
              Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1)),
            );
          }
          expect(policy.delayAfter(maxAttempts)).toBeNull();
        },
      ),
    );
  });

  /**
   * The worker's contract, for any mix of keys and failure schedules: a
   * message that fails fewer than maxAttempts times is delivered exactly once
   * (this transport never loses acks), one that fails every time ends up dead,
   * and within a key, delivery follows publish order with nothing overtaking
   * a dead or still-retrying predecessor.
   */
  test("the worker delivers, retries and orders as specified", async () => {
    const MAX = 4;
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            key: fc.constantFrom("a", "b", "c", "d"),
            failures: fc.nat({ max: MAX + 1 }),
          }),
          {
            minLength: 1,
            maxLength: 25,
          },
        ),
        fc.integer({ min: 1, max: 7 }),
        async (messages, batchSize) => {
          const clock = fakeClock();
          const store = new MemoryOutboxStore(clock.fn);
          const transport = new MemoryTransport();
          const outbox = new Outbox({ store, now: clock.fn });
          const failuresLeft = new Map<string, number>();
          const plan: { id: string; key: string; dies: boolean }[] = [];
          for (const [i, m] of messages.entries()) {
            const { envelope } = await memoryTransaction((tx) =>
              outbox.publish(tx, OrderPaid, { orderId: m.key, amountPaise: i }),
            );
            failuresLeft.set(envelope.id, m.failures);
            plan.push({ id: envelope.id, key: m.key, dies: m.failures >= MAX });
          }
          transport.failWith = (e) => {
            const left = failuresLeft.get(e.id)!;
            if (left === 0) return null;
            failuresLeft.set(e.id, left - 1);
            return "503";
          };
          const worker = new RelayWorker({
            store,
            transport,
            batchSize,
            retry: new RetryPolicy({ maxAttempts: MAX, baseDelayMs: 100, maxDelayMs: 1_000 }),
            now: clock.fn,
          });
          for (let i = 0; i < 500; i++) {
            await worker.tick();
            clock.tick(1_000); // every retry delay has passed
            if (store.rows.every((r) => r.status !== "pending")) break;
          }

          const delivered = transport.sent.map((e) => e.id);
          expect(new Set(delivered).size).toBe(delivered.length);
          const expectedDead = new Set<string>();
          for (const key of ["a", "b", "c", "d"]) {
            const ofKey = plan.filter((p) => p.key === key);
            // Dead letters do not block a key (they are no longer pending), so
            // every survivor of a key is delivered, in publish order.
            const survivors = ofKey.filter((p) => !p.dies).map((p) => p.id);
            expect(delivered.filter((id) => ofKey.some((p) => p.id === id))).toEqual(survivors);
            for (const p of ofKey) if (p.dies) expectedDead.add(p.id);
          }
          expect(
            new Set(store.rows.filter((r) => r.status === "dead").map((r) => r.envelope.id)),
          ).toEqual(expectedDead);
        },
      ),
      { numRuns: 150 },
    );
  });
});
