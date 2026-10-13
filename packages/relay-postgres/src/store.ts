import type {
  ClaimedMessage,
  DeadLetter,
  DeadLetterFilter,
  Envelope,
  InboxStore,
  OutboxRecord,
  OutboxStats,
  OutboxStore,
  Sql,
} from "@rishav-bhardwaz/relay-core";
import { quoteSchema } from "./schema.js";

interface OutboxRow {
  id: string;
  type: string;
  key: string | null;
  payload: unknown;
  headers: Record<string, string> | string;
  occurred_at: Date | string;
  attempts: number;
  last_error?: string | null;
  updated_at?: Date | string;
}

const json = <T>(value: T | string): T => (typeof value === "string" ? JSON.parse(value) : value);
const iso = (value: Date | string): string => new Date(value).toISOString();

function toEnvelope(row: OutboxRow): Envelope {
  return {
    id: row.id,
    type: row.type,
    key: row.key,
    payload: json(row.payload),
    headers: json(row.headers),
    occurredAt: iso(row.occurred_at),
  };
}

export interface PostgresOutboxStoreOptions {
  /** Runs relay's own statements (claims, settles) - a pool, not a transaction. */
  sql: Sql;
  schema?: string;
}

/**
 * The outbox on Postgres. Workers coordinate only through row state:
 * `FOR UPDATE SKIP LOCKED` hands each worker disjoint rows, a lease
 * (`locked_until`) frees the rows of a worker that died, and settles are
 * fenced by `locked_by` so a worker that lost its lease cannot overwrite the
 * outcome of the worker that took over.
 */
export class PostgresOutboxStore implements OutboxStore {
  readonly #sql: Sql;
  readonly #s: string;

  constructor(options: PostgresOutboxStoreOptions) {
    this.#sql = options.sql;
    this.#s = quoteSchema(options.schema ?? "relay");
  }

  async insert(tx: Sql, records: readonly OutboxRecord[]): Promise<{ duplicates: string[] }> {
    if (records.length === 0) return { duplicates: [] };
    const column = <T>(pick: (r: OutboxRecord) => T) => records.map(pick);
    // One statement for any batch size: arrays in, unnest, conflicts on the
    // dedupe index dropped. Everything travels as text[] and is cast in SQL,
    // which every driver (pg, Prisma) serialises the same way.
    const inserted = await tx.query<{ id: string }>(
      `INSERT INTO ${this.#s}.outbox
         (id, type, key, payload, headers, occurred_at, dedupe_key, available_at)
       SELECT u.id::uuid, u.type, u.key, u.payload::jsonb, u.headers::jsonb,
              u.occurred_at::timestamptz, u.dedupe_key, u.available_at::timestamptz
         FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
                     $6::text[], $7::text[], $8::text[])
              AS u(id, type, key, payload, headers, occurred_at, dedupe_key, available_at)
       ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING
       RETURNING id::text`,
      [
        column((r) => r.envelope.id),
        column((r) => r.envelope.type),
        column((r) => r.envelope.key),
        column((r) => JSON.stringify(r.envelope.payload)),
        column((r) => JSON.stringify(r.envelope.headers)),
        column((r) => r.envelope.occurredAt),
        column((r) => r.dedupeKey),
        column((r) => r.availableAt.toISOString()),
      ],
    );
    const written = new Set(inserted.map((r) => r.id));
    return { duplicates: records.map((r) => r.envelope.id).filter((id) => !written.has(id)) };
  }

  async claim(workerId: string, limit: number, leaseMs: number): Promise<ClaimedMessage[]> {
    // A row is claimable when it is due, nobody holds a live lease on it, and
    // it is the oldest pending row of its key. A held head row is skipped by
    // SKIP LOCKED *and* still blocks its successors through NOT EXISTS, so a
    // key never has two messages in flight.
    const rows = await this.#sql.query<OutboxRow>(
      `WITH candidates AS (
         SELECT o.id
           FROM ${this.#s}.outbox o
          WHERE o.status = 'pending'
            AND o.available_at <= now()
            AND (o.locked_until IS NULL OR o.locked_until < now())
            AND (o.key IS NULL OR NOT EXISTS (
                  SELECT 1 FROM ${this.#s}.outbox p
                   WHERE p.status = 'pending' AND p.key = o.key AND p.id < o.id))
          ORDER BY o.available_at, o.id
          LIMIT $2
          FOR UPDATE SKIP LOCKED
       )
       UPDATE ${this.#s}.outbox o
          SET locked_by = $1,
              locked_until = now() + $3::integer * interval '1 millisecond',
              attempts = o.attempts + 1,
              updated_at = now()
         FROM candidates c
        WHERE o.id = c.id
       RETURNING o.id::text, o.type, o.key, o.payload, o.headers, o.occurred_at, o.attempts`,
      [workerId, limit, Math.ceil(leaseMs)],
    );
    return rows
      .map((row) => ({ envelope: toEnvelope(row), attempt: Number(row.attempts) }))
      .sort((a, b) => (a.envelope.id < b.envelope.id ? -1 : 1));
  }

  async complete(workerId: string, ids: readonly string[]): Promise<void> {
    if (ids.length === 0) return;
    await this.#sql.query(
      `UPDATE ${this.#s}.outbox
          SET status = 'delivered', delivered_at = now(), updated_at = now(),
              locked_by = NULL, locked_until = NULL
        WHERE id = ANY($1::text[]::uuid[]) AND locked_by = $2 AND status = 'pending'`,
      [[...ids], workerId],
    );
  }

  async fail(workerId: string, id: string, error: string, retryInMs: number | null): Promise<void> {
    await this.#sql.query(
      `UPDATE ${this.#s}.outbox
          SET status = CASE WHEN $4::integer IS NULL THEN 'dead' ELSE 'pending' END,
              available_at = CASE WHEN $4::integer IS NULL THEN available_at
                                  ELSE now() + $4::integer * interval '1 millisecond' END,
              last_error = left($3, 2000),
              locked_by = NULL, locked_until = NULL, updated_at = now()
        WHERE id = $2::uuid AND locked_by = $1 AND status = 'pending'`,
      [workerId, id, error, retryInMs === null ? null : Math.ceil(retryInMs)],
    );
  }

  async stats(): Promise<OutboxStats> {
    const [row] = await this.#sql.query<{
      pending: number;
      oldest: number;
      dead: number;
      in_flight: number;
    }>(
      `SELECT count(*) FILTER (WHERE status = 'pending')::integer AS pending,
              coalesce(extract(epoch FROM now() - min(available_at)
                FILTER (WHERE status = 'pending' AND available_at <= now())), 0)::float8 AS oldest,
              count(*) FILTER (WHERE status = 'dead')::integer AS dead,
              count(*) FILTER (WHERE status = 'pending' AND locked_until > now())::integer AS in_flight
         FROM ${this.#s}.outbox
        WHERE status <> 'delivered'`,
    );
    return {
      pending: Number(row?.pending ?? 0),
      oldestPendingSeconds: Math.max(0, Number(row?.oldest ?? 0)),
      dead: Number(row?.dead ?? 0),
      inFlight: Number(row?.in_flight ?? 0),
    };
  }

  #deadWhere(filter: DeadLetterFilter): { where: string; params: unknown[] } {
    const clauses = ["status = 'dead'"];
    const params: unknown[] = [];
    if (filter.type) {
      params.push(filter.type);
      clauses.push(`type = $${params.length}`);
    }
    if (filter.ids) {
      params.push([...filter.ids]);
      clauses.push(`id = ANY($${params.length}::text[]::uuid[])`);
    }
    return { where: clauses.join(" AND "), params };
  }

  async deadLetters(filter: DeadLetterFilter = {}): Promise<DeadLetter[]> {
    const { where, params } = this.#deadWhere(filter);
    params.push(filter.limit ?? 100);
    const rows = await this.#sql.query<OutboxRow>(
      `SELECT id::text, type, key, payload, headers, occurred_at, attempts, last_error, updated_at
         FROM ${this.#s}.outbox WHERE ${where}
        ORDER BY updated_at DESC LIMIT $${params.length}`,
      params,
    );
    return rows.map((row) => ({
      envelope: toEnvelope(row),
      attempts: Number(row.attempts),
      lastError: row.last_error ?? null,
      failedAt: new Date(row.updated_at ?? 0),
    }));
  }

  async replay(filter: DeadLetterFilter = {}): Promise<number> {
    const { where, params } = this.#deadWhere(filter);
    const limit = filter.limit ? `ORDER BY id LIMIT ${Math.floor(filter.limit)}` : "";
    const rows = await this.#sql.query(
      `UPDATE ${this.#s}.outbox
          SET status = 'pending', attempts = 0, available_at = now(),
              last_error = NULL, updated_at = now()
        WHERE id IN (SELECT id FROM ${this.#s}.outbox WHERE ${where} ${limit})
       RETURNING id`,
      params,
    );
    return rows.length;
  }

  async purgeDelivered(olderThan: Date, batchSize = 5_000): Promise<number> {
    // Small batches: one huge DELETE holds locks and bloats WAL in one go.
    let total = 0;
    for (;;) {
      const rows = await this.#sql.query(
        `DELETE FROM ${this.#s}.outbox
          WHERE id IN (SELECT id FROM ${this.#s}.outbox
                        WHERE status = 'delivered' AND delivered_at < $1::timestamptz
                        LIMIT $2)
         RETURNING id`,
        [olderThan.toISOString(), batchSize],
      );
      total += rows.length;
      if (rows.length < batchSize) return total;
    }
  }
}

export interface PostgresInboxOptions {
  schema?: string;
  /** Needed only for `purge`; `record` always runs on the handler's transaction. */
  sql?: Sql;
}

/** Inbox rows on Postgres: the primary key (consumer, message_id) is the dedupe. */
export class PostgresInbox implements InboxStore {
  readonly #s: string;
  readonly #sql: Sql | undefined;

  constructor(options: PostgresInboxOptions = {}) {
    this.#s = quoteSchema(options.schema ?? "relay");
    this.#sql = options.sql;
  }

  async record(tx: Sql, consumer: string, envelope: Envelope): Promise<boolean> {
    // A concurrent duplicate blocks here on the primary key until the first
    // transaction ends: conflict after its commit, insert after its rollback.
    const rows = await tx.query(
      `INSERT INTO ${this.#s}.inbox (consumer, message_id, type)
       VALUES ($1, $2::uuid, $3)
       ON CONFLICT (consumer, message_id) DO NOTHING
       RETURNING 1 AS inserted`,
      [consumer, envelope.id, envelope.type],
    );
    return rows.length === 1;
  }

  /**
   * Forget inbox rows older than the longest redelivery window you expect
   * (SQS retention is at most 14 days). Returns how many were removed.
   */
  async purge(olderThan: Date, batchSize = 5_000): Promise<number> {
    if (!this.#sql) throw new Error("PostgresInbox.purge needs the `sql` option");
    let total = 0;
    for (;;) {
      const rows = await this.#sql.query(
        `DELETE FROM ${this.#s}.inbox
          WHERE (consumer, message_id) IN (
            SELECT consumer, message_id FROM ${this.#s}.inbox
             WHERE processed_at < $1::timestamptz LIMIT $2)
         RETURNING 1`,
        [olderThan.toISOString(), batchSize],
      );
      total += rows.length;
      if (rows.length < batchSize) return total;
    }
  }
}
