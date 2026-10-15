import { describe, expect, test } from "bun:test";
import pg from "pg";
import { PgNotifyWaker } from "../src/waker.ts";
import { UserSignedUp } from "./fixtures.ts";
import { PG_URL, postgresAvailable, usePostgres } from "./harness.ts";

const available = await postgresAvailable();

describe.skipIf(!available)("PgNotifyWaker", () => {
  const db = usePostgres();
  const connect = async () => {
    const client = new pg.Client({ connectionString: PG_URL });
    await client.connect();
    return client;
  };

  test("a committed publish wakes a waiting worker at once", async () => {
    const waker = new PgNotifyWaker({ connect, schema: db.schema });
    await waker.start();
    expect(waker.listening).toBe(true);
    await waker.wait(10, new AbortController().signal); // drain the start-up signal
    const started = performance.now();
    const waiting = waker.wait(5_000, new AbortController().signal);
    await db.transaction((tx) => db.outbox.publish(tx, UserSignedUp, { userId: "u-1" }));
    await waiting;
    expect(performance.now() - started).toBeLessThan(1_000);
    await waker.close();
  });

  test("a rolled-back publish wakes nobody", async () => {
    const waker = new PgNotifyWaker({ connect, schema: db.schema });
    await waker.start();
    await waker.wait(10, new AbortController().signal);
    const started = performance.now();
    const waiting = waker.wait(300, new AbortController().signal);
    await db
      .transaction(async (tx) => {
        await db.outbox.publish(tx, UserSignedUp, { userId: "u-2" });
        throw new Error("rollback");
      })
      .catch(() => {});
    await waiting;
    expect(performance.now() - started).toBeGreaterThanOrEqual(290);
    await waker.close();
  });

  test("a notification between waits is not lost", async () => {
    const waker = new PgNotifyWaker({ connect, schema: db.schema });
    await waker.start();
    await waker.wait(10, new AbortController().signal);
    await db.transaction((tx) => db.outbox.publish(tx, UserSignedUp, { userId: "u-3" }));
    await Bun.sleep(100);
    const started = performance.now();
    await waker.wait(5_000, new AbortController().signal);
    expect(performance.now() - started).toBeLessThan(50);
    await waker.close();
  });

  test("an unreachable database degrades to polling and keeps retrying", async () => {
    const errors: unknown[] = [];
    const waker = new PgNotifyWaker({
      connect: () => Promise.reject(new Error("ECONNREFUSED")),
      reconnectDelayMs: 10,
      onError: (e) => errors.push(e),
    });
    await waker.start();
    expect(waker.listening).toBe(false);
    const started = performance.now();
    await waker.wait(50, new AbortController().signal);
    expect(performance.now() - started).toBeGreaterThanOrEqual(45);
    await Bun.sleep(40);
    expect(errors.length).toBeGreaterThan(1);
    await waker.close();
  });

  test("abort ends a wait early", async () => {
    const waker = new PgNotifyWaker({ connect, schema: db.schema });
    const abort = new AbortController();
    const started = performance.now();
    setTimeout(() => abort.abort(), 20);
    await waker.wait(5_000, abort.signal);
    expect(performance.now() - started).toBeLessThan(500);
  });
});
