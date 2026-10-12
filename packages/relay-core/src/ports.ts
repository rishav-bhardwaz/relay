import type { Envelope } from "./envelope.js";

/**
 * The one database capability relay needs: run a parameterised statement.
 * Adapters exist for `pg` and Prisma; anything with positional `$1` params fits.
 */
export interface Sql {
  query<T = Record<string, unknown>>(text: string, params?: readonly unknown[]): Promise<T[]>;
}

/** Run `work` in a transaction and commit, or roll back if it throws. */
export type Transactor = <T>(work: (tx: Sql) => Promise<T>) => Promise<T>;

export interface OutboxRecord {
  envelope: Envelope;
  /** Business-level dedupe: a second publish with the same key is dropped. */
  dedupeKey: string | null;
  availableAt: Date;
}

export interface ClaimedMessage {
  envelope: Envelope;
  /** Attempts so far, this one included. */
  attempt: number;
}

export interface OutboxStats {
  pending: number;
  /** Seconds the oldest deliverable message has waited; 0 when none. */
  oldestPendingSeconds: number;
  dead: number;
  inFlight: number;
}

export interface DeadLetter {
  envelope: Envelope;
  attempts: number;
  lastError: string | null;
  failedAt: Date;
}

export interface DeadLetterFilter {
  type?: string;
  ids?: readonly string[];
  limit?: number;
}

export interface OutboxStore {
  /** Insert inside the caller's transaction. Returns ids dropped by dedupe key. */
  insert(tx: Sql, records: readonly OutboxRecord[]): Promise<{ duplicates: string[] }>;
  /**
   * Lease up to `limit` deliverable messages to `workerId`: due, not leased by
   * a live worker, and the oldest pending message of their key.
   */
  claim(workerId: string, limit: number, leaseMs: number): Promise<ClaimedMessage[]>;
  /** Mark delivered. Only rows this worker still holds are touched. */
  complete(workerId: string, ids: readonly string[]): Promise<void>;
  /**
   * Release with an error: retry after `retryInMs`, or dead-letter when null.
   * A delay rather than a timestamp, so the store applies it on its own clock
   * - the same clock its leases use.
   */
  fail(workerId: string, id: string, error: string, retryInMs: number | null): Promise<void>;
  stats(): Promise<OutboxStats>;
  deadLetters(filter?: DeadLetterFilter): Promise<DeadLetter[]>;
  /** Put dead letters back in line with a fresh attempt budget. Returns how many. */
  replay(filter?: DeadLetterFilter): Promise<number>;
  /** Delete delivered messages older than `olderThan`. Returns how many. */
  purgeDelivered(olderThan: Date, batchSize?: number): Promise<number>;
}

export interface InboxStore {
  /**
   * Record that `consumer` processed `envelope`, inside the handler's
   * transaction. Returns false when it already had: a duplicate delivery.
   */
  record(tx: Sql, consumer: string, envelope: Envelope): Promise<boolean>;
}

/** Wakes the relay worker early when new messages arrive (e.g. Postgres LISTEN). */
export interface Waker {
  /** Resolve after `ms`, on a notification, or when `signal` aborts - whichever is first. */
  wait(ms: number, signal: AbortSignal): Promise<void>;
  close(): Promise<void>;
}

export type SendResult =
  { id: string; ok: true } | { id: string; ok: false; error: string; permanent?: boolean };

/** Moves envelopes to the outside world: SQS, BullMQ, webhooks, ... */
export interface Transport {
  readonly name: string;
  send(batch: readonly Envelope[]): Promise<SendResult[]>;
  close?(): Promise<void>;
}
