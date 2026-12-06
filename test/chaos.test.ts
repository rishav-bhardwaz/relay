/**
 * Chaos: four workers and three consumers against real Postgres, with a
 * transport that fails, stalls past its lease and loses acks, consumers whose
 * handlers crash, a broker that redelivers, a worker that dies mid-run, and
 * transactions that roll back. Whatever happens, every committed event must
 * take effect exactly once, rolled-back events never, and each key's events
 * must first arrive in publish order.
 *
 * Reproduce a failure with RELAY_CHAOS_SEED=<seed printed on failure>.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import {
  Consumer,
  defineEvent,
  type Envelope,
  Outbox,
  RelayWorker,
  RetryPolicy,
  type SendResult,
  type Transport,
} from "@rishav-bhardwaz/relay-core";
import {
  migrate,
  PostgresInbox,
  PostgresOutboxStore,
  pgSql,
  pgTransaction,
} from "@rishav-bhardwaz/relay-postgres";
import pg from "pg";
import { z } from "zod";

const url = process.env.RELAY_TEST_PG_URL!;
const available = await new pg.Client({ connectionString: url, connectionTimeoutMillis: 1_500 })
  .connect()
  .then(async (c) => {
    await c.end();
    return true;
  })
  .catch(() => false);

const seed = Number(process.env.RELAY_CHAOS_SEED ?? Math.floor(Math.random() * 2 ** 31));
function mulberry32(a: number) {
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const random = mulberry32(seed);
const LEASE_MS = 300;

const Moved = defineEvent(
  "ledger.moved",
  1,
  z.object({ account: z.string(), seq: z.number().int() }),
  {
    key: (p) => p.account,
  },
);

/** A broker that receives what the transport sends, and redelivers on request. */
class Broker {
  readonly queue: Envelope[] = [];
  readonly arrivals: Envelope[] = [];
  push(e: Envelope) {
    this.queue.push(structuredClone(e));
    this.arrivals.push(e);
  }
}

class ChaosTransport implements Transport {
  readonly name = "chaos";
  stats = { failed: 0, stalled: 0, lostAcks: 0 };
  constructor(private readonly broker: Broker) {}

  async send(batch: readonly Envelope[]): Promise<SendResult[]> {
    const results: SendResult[] = [];
    for (const e of batch) {
      const r = random();
      if (r < 0.15) {
        this.stats.failed++;
        results.push({ id: e.id, ok: false, error: "503 from broker" });
        continue;
      }
      if (r < 0.2) {
        this.stats.stalled++;
        await Bun.sleep(LEASE_MS * 1.5); // past the lease: another worker takes over
      }
      this.broker.push(e);
      if (r >= 0.2 && r < 0.3) {
        this.stats.lostAcks++; // the broker has it, the worker never hears so
        results.push({ id: e.id, ok: false, error: "socket hang up" });
        continue;
      }
      results.push({ id: e.id, ok: true });
    }
    return results;
  }
}

describe.skipIf(!available)(`chaos (seed ${seed})`, () => {
  const schema = `chaos_${randomBytes(4).toString("hex")}`;
  const pool = new pg.Pool({ connectionString: url, max: 30 });
  const sql = pgSql(pool);
  const transaction = pgTransaction(pool);
  const store = new PostgresOutboxStore({ sql, schema });
  const outbox = new Outbox({ store });

  beforeAll(async () => {
    await migrate(transaction, schema);
    // No unique constraint on purpose: a double effect must show up as a row.
    await pool.query(
      `CREATE TABLE "${schema}".effects (message_id uuid NOT NULL, account text NOT NULL, seq int NOT NULL)`,
    );
  });
  afterAll(async () => {
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await pool.end();
  });

  test("exactly-once effects and per-key order survive failures everywhere", async () => {
    const ACCOUNTS = 12;
    const PER_ACCOUNT = 20;
    const committed = new Map<string, { account: string; seq: number }>();
    const rolledBack = new Set<string>();

    // Writes to one account are serialised, as an application's row lock on
    // the account would serialise them; different accounts publish at once.
    const publishing = Promise.all(
      Array.from({ length: ACCOUNTS }, async (_, a) => {
        const account = `acct-${a}`;
        for (let seq = 0; seq < PER_ACCOUNT; seq++) {
          const rollback = random() < 0.1;
          let id = "";
          await transaction(async (tx) => {
            ({
              envelope: { id },
            } = await outbox.publish(tx, Moved, { account, seq }));
            if (rollback) throw new Error("business rule failed");
          }).catch(() => {});
          if (rollback) rolledBack.add(id);
          else committed.set(id, { account, seq });
        }
      }),
    );

    const broker = new Broker();
    const transport = new ChaosTransport(broker);
    const retry = new RetryPolicy({ maxAttempts: 1_000, baseDelayMs: 5, maxDelayMs: 40 }, random);
    const workerOptions = { store, transport, retry, batchSize: 10, leaseMs: LEASE_MS, idleMs: 20 };
    const workers = Array.from({ length: 4 }, () => new RelayWorker(workerOptions));
    for (const w of workers) w.start();

    let handlerCrashes = 0;
    let redeliveries = 0;
    const consumer = new Consumer({
      name: "ledger",
      inbox: new PostgresInbox({ schema }),
      transaction,
    }).on(Moved, async (p, { tx, envelope }) => {
      await tx.query(`INSERT INTO "${schema}".effects VALUES ($1, $2, $3)`, [
        envelope.id,
        p.account,
        p.seq,
      ]);
      if (random() < 0.1) {
        handlerCrashes++;
        throw new Error("handler crashed after its write"); // the write must roll back too
      }
    });

    let stop = false;
    const consumers = Array.from({ length: 3 }, async () => {
      while (!stop || broker.queue.length > 0) {
        const message = broker.queue.shift();
        if (!message) {
          await Bun.sleep(5);
          continue;
        }
        // Sometimes the broker delivers the same message to two consumers at once.
        const copies = random() < 0.1 ? 2 : 1;
        const results = await Promise.allSettled(
          Array.from({ length: copies }, () => consumer.handle(message)),
        );
        if (results.some((r) => r.status === "rejected")) {
          redeliveries++;
          broker.queue.push(message); // nack: the broker redelivers
        }
      }
    });

    await publishing;
    // A worker dies mid-run; its leases expire and the others pick its rows up.
    await Bun.sleep(150);
    await workers[0]!.stop();
    workers[0] = new RelayWorker(workerOptions);
    workers[0].start();

    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const stats = await store.stats();
      if (stats.pending === 0 && broker.queue.length === 0) break;
      await Bun.sleep(50);
    }
    stop = true;
    await Promise.all(workers.map((w) => w.stop()));
    await Promise.all(consumers);

    // Exactly once: one effect per committed event, none for rolled-back ones.
    const { rows } = await pool.query<{ message_id: string; n: number }>(
      `SELECT message_id::text, count(*)::int AS n FROM "${schema}".effects GROUP BY message_id`,
    );
    const effects = new Map(rows.map((r) => [r.message_id, r.n]));
    expect([...effects.values()].filter((n) => n !== 1)).toEqual([]);
    expect(new Set(effects.keys())).toEqual(new Set(committed.keys()));
    for (const id of rolledBack) expect(broker.arrivals.some((e) => e.id === id)).toBe(false);
    expect(await store.stats()).toMatchObject({ pending: 0, dead: 0 });

    // Order: each account's events first reach the broker in publish order.
    const seen = new Set<string>();
    const firstArrival = new Map<string, number[]>();
    for (const e of broker.arrivals) {
      if (seen.has(e.id)) continue;
      seen.add(e.id);
      const { account, seq } = e.payload as { account: string; seq: number };
      firstArrival.set(account, [...(firstArrival.get(account) ?? []), seq]);
    }
    for (const [account, seqs] of firstArrival) {
      const expected = [...committed.values()]
        .filter((c) => c.account === account)
        .map((c) => c.seq);
      expect({ account, seqs }).toEqual({ account, seqs: expected });
    }

    // The run must actually have been chaotic, or it proves nothing.
    expect(broker.arrivals.length).toBeGreaterThan(committed.size);
    expect(transport.stats.failed).toBeGreaterThan(0);
    expect(transport.stats.lostAcks).toBeGreaterThan(0);
    expect(handlerCrashes).toBeGreaterThan(0);
    expect(redeliveries).toBeGreaterThan(0);
    console.log(
      `[chaos seed=${seed}] ${committed.size} committed, ${rolledBack.size} rolled back, ` +
        `${broker.arrivals.length} broker arrivals, ${JSON.stringify(transport.stats)}, ` +
        `${handlerCrashes} handler crashes, ${redeliveries} redeliveries`,
    );
  }, 90_000);
});
