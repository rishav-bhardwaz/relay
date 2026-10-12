/**
 * In-memory implementations for unit tests - yours and ours. They follow the
 * same rules as the Postgres store (leases, per-key order, dedupe, rollback)
 * so a handler tested here behaves the same in production.
 *
 *   import { memoryRelay } from "@rishav-bhardwaz/relay-core/testing";
 */
import type { Envelope } from "./envelope.js";
import type {
  ClaimedMessage,
  DeadLetter,
  DeadLetterFilter,
  InboxStore,
  OutboxRecord,
  OutboxStats,
  OutboxStore,
  SendResult,
  Sql,
  Transactor,
  Transport,
} from "./ports.js";

/** A transaction handle: writes made through it apply only on commit. */
export class MemoryTx implements Sql {
  readonly #onCommit: (() => void)[] = [];
  readonly #onFinish: ((committed: boolean) => void)[] = [];
  #done = false;

  query<T>(): Promise<T[]> {
    return Promise.reject(new Error("MemoryTx does not run SQL"));
  }

  stage(apply: () => void): void {
    if (this.#done) throw new Error("transaction already finished");
    this.#onCommit.push(apply);
  }

  onFinish(callback: (committed: boolean) => void): void {
    this.#onFinish.push(callback);
  }

  commit(): void {
    this.#done = true;
    for (const apply of this.#onCommit) apply();
    for (const callback of this.#onFinish) callback(true);
  }

  rollback(): void {
    this.#done = true;
    for (const callback of this.#onFinish) callback(false);
  }
}

/** A Transactor over MemoryTx: commit on success, discard on throw. */
export const memoryTransaction: Transactor = async (work) => {
  const tx = new MemoryTx();
  try {
    const result = await work(tx);
    tx.commit();
    return result;
  } catch (error) {
    tx.rollback();
    throw error;
  }
};

/** Apply now if outside a MemoryTx, else stage for commit. */
function write(tx: Sql, apply: () => void): void {
  if (tx instanceof MemoryTx) tx.stage(apply);
  else apply();
}

interface Row {
  envelope: Envelope;
  dedupeKey: string | null;
  status: "pending" | "delivered" | "dead";
  attempts: number;
  availableAt: number;
  lockedBy: string | null;
  lockedUntil: number;
  lastError: string | null;
  deliveredAt: number | null;
  updatedAt: number;
}

export class MemoryOutboxStore implements OutboxStore {
  readonly rows: Row[] = [];

  constructor(private readonly now: () => number = Date.now) {}

  async insert(tx: Sql, records: readonly OutboxRecord[]): Promise<{ duplicates: string[] }> {
    const duplicates: string[] = [];
    const keys = new Set(this.rows.map((r) => r.dedupeKey).filter(Boolean));
    const fresh: Row[] = [];
    for (const record of records) {
      if (record.dedupeKey !== null && keys.has(record.dedupeKey)) {
        duplicates.push(record.envelope.id);
        continue;
      }
      if (record.dedupeKey !== null) keys.add(record.dedupeKey);
      fresh.push({
        envelope: structuredClone(record.envelope),
        dedupeKey: record.dedupeKey,
        status: "pending",
        attempts: 0,
        availableAt: record.availableAt.getTime(),
        lockedBy: null,
        lockedUntil: 0,
        lastError: null,
        deliveredAt: null,
        updatedAt: this.now(),
      });
    }
    write(tx, () => this.rows.push(...fresh));
    return { duplicates };
  }

  async claim(workerId: string, limit: number, leaseMs: number): Promise<ClaimedMessage[]> {
    const now = this.now();
    const pending = this.rows
      .filter((r) => r.status === "pending")
      .sort((a, b) => (a.envelope.id < b.envelope.id ? -1 : 1));
    const heads = new Set<string>();
    const claimed: ClaimedMessage[] = [];
    for (const row of pending) {
      const key = row.envelope.key;
      const isHead = key === null || !heads.has(key);
      if (key !== null) heads.add(key);
      if (!isHead || row.availableAt > now || row.lockedUntil > now) continue;
      row.lockedBy = workerId;
      row.lockedUntil = now + leaseMs;
      row.attempts += 1;
      claimed.push({ envelope: structuredClone(row.envelope), attempt: row.attempts });
      if (claimed.length >= limit) break;
    }
    return claimed;
  }

  async complete(workerId: string, ids: readonly string[]): Promise<void> {
    const wanted = new Set(ids);
    for (const row of this.rows) {
      if (wanted.has(row.envelope.id) && row.lockedBy === workerId && row.status === "pending") {
        Object.assign(row, {
          status: "delivered",
          deliveredAt: this.now(),
          lockedBy: null,
          lockedUntil: 0,
        });
      }
    }
  }

  async fail(workerId: string, id: string, error: string, retryInMs: number | null): Promise<void> {
    const row = this.rows.find((r) => r.envelope.id === id);
    if (!row || row.lockedBy !== workerId || row.status !== "pending") return;
    row.lastError = error;
    row.lockedBy = null;
    row.lockedUntil = 0;
    row.updatedAt = this.now();
    if (retryInMs === null) row.status = "dead";
    else row.availableAt = this.now() + retryInMs;
  }

  async stats(): Promise<OutboxStats> {
    const now = this.now();
    const pending = this.rows.filter((r) => r.status === "pending");
    const due = pending.filter((r) => r.availableAt <= now).map((r) => r.availableAt);
    return {
      pending: pending.length,
      oldestPendingSeconds: due.length ? Math.max(0, (now - Math.min(...due)) / 1000) : 0,
      dead: this.rows.filter((r) => r.status === "dead").length,
      inFlight: pending.filter((r) => r.lockedUntil > now).length,
    };
  }

  #dead(filter: DeadLetterFilter): Row[] {
    const ids = filter.ids ? new Set(filter.ids) : null;
    return this.rows
      .filter(
        (r) =>
          r.status === "dead" &&
          (!filter.type || r.envelope.type === filter.type) &&
          (!ids || ids.has(r.envelope.id)),
      )
      .slice(0, filter.limit ?? Number.POSITIVE_INFINITY);
  }

  async deadLetters(filter: DeadLetterFilter = {}): Promise<DeadLetter[]> {
    return this.#dead(filter).map((r) => ({
      envelope: structuredClone(r.envelope),
      attempts: r.attempts,
      lastError: r.lastError,
      failedAt: new Date(r.updatedAt),
    }));
  }

  async replay(filter: DeadLetterFilter = {}): Promise<number> {
    const rows = this.#dead(filter);
    for (const row of rows) {
      Object.assign(row, {
        status: "pending",
        attempts: 0,
        availableAt: this.now(),
        lastError: null,
      });
    }
    return rows.length;
  }

  async purgeDelivered(olderThan: Date): Promise<number> {
    const cutoff = olderThan.getTime();
    const before = this.rows.length;
    const keep = this.rows.filter(
      (r) => !(r.status === "delivered" && (r.deliveredAt ?? 0) < cutoff),
    );
    this.rows.splice(0, this.rows.length, ...keep);
    return before - keep.length;
  }

  /** Test helper: expire every lease, as if all workers had crashed. */
  expireLeases(): void {
    for (const row of this.rows) row.lockedUntil = 0;
  }
}

export class MemoryInbox implements InboxStore {
  readonly seen = new Set<string>();
  /** Ids claimed by a transaction that has not finished, like a row lock on a unique index. */
  readonly #reserved = new Map<string, Promise<boolean>>();

  async record(tx: Sql, consumer: string, envelope: Envelope): Promise<boolean> {
    const id = `${consumer}\u0000${envelope.id}`;
    for (;;) {
      if (this.seen.has(id)) return false;
      const holder = this.#reserved.get(id);
      if (!holder) break;
      // Postgres blocks the second insert until the first transaction ends:
      // a commit makes this a duplicate, a rollback lets us take the id.
      if (await holder) return false;
    }
    if (!(tx instanceof MemoryTx)) {
      this.seen.add(id);
      return true;
    }
    let finish!: (committed: boolean) => void;
    this.#reserved.set(id, new Promise((resolve) => (finish = resolve)));
    tx.stage(() => this.seen.add(id));
    tx.onFinish((committed) => {
      this.#reserved.delete(id);
      finish(committed);
    });
    return true;
  }
}

/** A transport that records what it sent, and can be told to fail. */
export class MemoryTransport implements Transport {
  readonly sent: Envelope[] = [];
  /** Return an error string to fail that envelope; `permanent:` prefix makes it permanent. */
  failWith: ((envelope: Envelope) => string | null) | null = null;

  constructor(readonly name = "memory") {}

  async send(batch: readonly Envelope[]): Promise<SendResult[]> {
    return batch.map((envelope) => {
      const error = this.failWith?.(envelope) ?? null;
      if (error === null) {
        this.sent.push(structuredClone(envelope));
        return { id: envelope.id, ok: true };
      }
      const permanent = error.startsWith("permanent:");
      return { id: envelope.id, ok: false, error, permanent };
    });
  }
}
