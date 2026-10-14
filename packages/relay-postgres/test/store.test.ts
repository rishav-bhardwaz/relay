import { beforeEach, describe, expect, test } from "bun:test";
import { pgSql } from "../src/pg.ts";
import { OrderPaid, UserSignedUp } from "./fixtures.ts";
import { postgresAvailable, usePostgres } from "./harness.ts";

const available = await postgresAvailable();

describe.skipIf(!available)("PostgresOutboxStore", () => {
  const db = usePostgres();
  beforeEach(() => db.reset());

  const paid = (orderId: string, extra = {}) =>
    db.transaction((tx) => db.outbox.publish(tx, OrderPaid, { orderId, amountPaise: 100 }, extra));

  test("publish writes the envelope in the caller's transaction", async () => {
    const { envelope } = await paid("o-1", { headers: { tenant: "t1" } });
    const [row] = await db.rows();
    expect(row).toMatchObject({
      type: "order.paid@v1",
      key: "o-1",
      status: "pending",
      attempts: 0,
    });
    expect(row!.payload).toEqual({ orderId: "o-1", amountPaise: 100 });
    expect(row!.headers).toEqual({ tenant: "t1" });
    const [claimed] = await db.store.claim("w", 10, 30_000);
    expect(claimed!.envelope).toEqual(envelope);
  });

  test("a rolled-back transaction leaves no message", async () => {
    await expect(
      db.transaction(async (tx) => {
        await db.outbox.publish(tx, UserSignedUp, { userId: "u-1" });
        throw new Error("rollback");
      }),
    ).rejects.toThrow("rollback");
    expect(await db.rows()).toHaveLength(0);
  });

  test("dedupe keys drop repeats, across and within publishes", async () => {
    const results = await db.transaction((tx) =>
      db.outbox.publishMany(tx, [
        { event: UserSignedUp, payload: { userId: "u-1" }, dedupeKey: "signup:u-1" },
        { event: UserSignedUp, payload: { userId: "u-1" }, dedupeKey: "signup:u-1" },
        { event: UserSignedUp, payload: { userId: "u-2" } },
      ]),
    );
    expect(results.map((r) => r.deduplicated)).toEqual([false, true, false]);
    const again = await db.transaction((tx) =>
      db.outbox.publish(tx, UserSignedUp, { userId: "u-1" }, { dedupeKey: "signup:u-1" }),
    );
    expect(again.deduplicated).toBe(true);
    expect(await db.rows()).toHaveLength(2);
  });

  test("claims respect availability and per-key order", async () => {
    await paid("o-1");
    await paid("o-1");
    await paid("o-2", { delayMs: 60_000 });
    await paid("o-3");
    const first = await db.store.claim("w", 10, 30_000);
    expect(first.map((m) => m.envelope.key)).toEqual(["o-1", "o-3"]);
    await db.store.complete(
      "w",
      first.map((m) => m.envelope.id),
    );
    const second = await db.store.claim("w", 10, 30_000);
    expect(second.map((m) => m.envelope.key)).toEqual(["o-1"]);
  });

  test("concurrent claimers never get the same row", async () => {
    for (let i = 0; i < 200; i++)
      await db.transaction((tx) => db.outbox.publish(tx, UserSignedUp, { userId: `u-${i}` }));
    const batches = await Promise.all(
      Array.from({ length: 8 }, (_, w) => db.store.claim(`w${w}`, 40, 30_000)),
    );
    const ids = batches.flat().map((m) => m.envelope.id);
    expect(ids).toHaveLength(200);
    expect(new Set(ids).size).toBe(200);
  });

  test("a held head row blocks its key for every other claimer", async () => {
    await paid("o-1");
    await paid("o-1");
    const [head] = await db.store.claim("a", 10, 30_000);
    expect(head!.envelope.key).toBe("o-1");
    expect(await db.store.claim("b", 10, 30_000)).toEqual([]);
  });

  test("an expired lease is reclaimed and the attempt counted", async () => {
    await paid("o-1");
    await db.store.claim("crashed", 10, 1);
    await Bun.sleep(20);
    const [again] = await db.store.claim("rescuer", 10, 30_000);
    expect(again!.attempt).toBe(2);
  });

  test("settles are fenced: a worker that lost its lease changes nothing", async () => {
    await paid("o-1");
    const [m] = await db.store.claim("slow", 10, 1);
    await Bun.sleep(20);
    await db.store.claim("fast", 10, 30_000);
    await db.store.complete("slow", [m!.envelope.id]);
    await db.store.fail("slow", m!.envelope.id, "late", null);
    const [row] = await db.rows();
    expect(row).toMatchObject({ status: "pending", locked_by: "fast" });
  });

  test("fail schedules a retry on the database clock, or dead-letters", async () => {
    await paid("o-1");
    await paid("o-2");
    const [a, b] = await db.store.claim("w", 10, 30_000);
    await db.store.fail("w", a!.envelope.id, "503", 60_000);
    await db.store.fail("w", b!.envelope.id, "x".repeat(5_000), null);
    const rows = await db.rows();
    expect(rows[0]).toMatchObject({ status: "pending", last_error: "503", locked_by: null });
    const delay = (rows[0]!.available_at as Date).getTime() - Date.now();
    expect(delay).toBeGreaterThan(50_000);
    expect(rows[1]).toMatchObject({ status: "dead" });
    expect((rows[1]!.last_error as string).length).toBe(2_000);
    expect(await db.store.claim("w", 10, 30_000)).toEqual([]);
  });

  test("a dead head no longer blocks its key", async () => {
    await paid("o-1");
    await paid("o-1");
    const [head] = await db.store.claim("w", 10, 30_000);
    await db.store.fail("w", head!.envelope.id, "poison", null);
    expect(await db.store.claim("w", 10, 30_000)).toHaveLength(1);
  });

  test("stats, dead letters and replay", async () => {
    await paid("o-1");
    await paid("o-2");
    await paid("o-3");
    const claimed = await db.store.claim("w", 2, 30_000);
    for (const m of claimed) await db.store.fail("w", m.envelope.id, "boom", null);
    expect(await db.store.stats()).toMatchObject({ pending: 1, dead: 2, inFlight: 0 });

    const dead = await db.store.deadLetters({ type: "order.paid@v1" });
    expect(dead.map((d) => d.lastError)).toEqual(["boom", "boom"]);
    expect(dead[0]!.envelope.payload).toMatchObject({ amountPaise: 100 });

    expect(await db.store.replay({ ids: [claimed[0]!.envelope.id] })).toBe(1);
    expect(await db.store.replay({ type: "user.signed_up@v1" })).toBe(0);
    expect(await db.store.replay()).toBe(1);
    const stats = await db.store.stats();
    expect(stats).toMatchObject({ pending: 3, dead: 0 });
    const [replayed] = await db.rows(`id = '${claimed[0]!.envelope.id}'`);
    expect(replayed).toMatchObject({ attempts: 0, last_error: null });
  });

  test("stats report how long the oldest due message has waited", async () => {
    await db.pool.query(
      `INSERT INTO "${db.schema}".outbox (id, type, payload, occurred_at, available_at)
       VALUES (gen_random_uuid(), 'x.y@v1', '{}', now(), now() - interval '90 seconds')`,
    );
    const stats = await db.store.stats();
    expect(stats.oldestPendingSeconds).toBeGreaterThan(89);
  });

  test("purgeDelivered removes old delivered rows in batches", async () => {
    for (let i = 0; i < 25; i++) await paid(`o-${i}`);
    const claimed = await db.store.claim("w", 100, 30_000);
    await db.store.complete(
      "w",
      claimed.map((m) => m.envelope.id),
    );
    await db.pool.query(
      `UPDATE "${db.schema}".outbox SET delivered_at = now() - interval '8 days'`,
    );
    await paid("fresh");
    expect(await db.store.purgeDelivered(new Date(Date.now() - 7 * 86_400_000), 10)).toBe(25);
    expect(await db.rows()).toHaveLength(1);
  });
});

describe.skipIf(!available)("PostgresInbox", () => {
  const db = usePostgres();

  test("the first record wins; the rest are duplicates", async () => {
    const envelope = {
      id: crypto.randomUUID(),
      type: "x.y@v1",
      key: null,
      payload: {},
      headers: {},
      occurredAt: "",
    };
    const first = await db.transaction((tx) => db.inbox.record(tx, "billing", envelope));
    const again = await db.transaction((tx) => db.inbox.record(tx, "billing", envelope));
    const other = await db.transaction((tx) => db.inbox.record(tx, "analytics", envelope));
    expect([first, again, other]).toEqual([true, false, true]);
  });

  test("a concurrent duplicate waits for the first transaction", async () => {
    const envelope = {
      id: crypto.randomUUID(),
      type: "x.y@v1",
      key: null,
      payload: {},
      headers: {},
      occurredAt: "",
    };
    const client = await db.pool.connect();
    await client.query("BEGIN");
    expect(await db.inbox.record(pgSql(client), "billing", envelope)).toBe(true);
    const second = db.transaction((tx) => db.inbox.record(tx, "billing", envelope));
    await Bun.sleep(50);
    await client.query("ROLLBACK"); // the first one fails ...
    client.release();
    expect(await second).toBe(true); // ... so the second one takes it
  });

  test("purge forgets old rows", async () => {
    await db.pool.query(
      `UPDATE "${db.schema}".inbox SET processed_at = now() - interval '30 days'`,
    );
    expect(await db.inbox.purge(new Date(Date.now() - 14 * 86_400_000))).toBeGreaterThan(0);
  });
});
