import type { Envelope } from "./envelope.js";
import type { EventDefinition, InputOf, PayloadOf } from "./events.js";
import { uuidv7 } from "./ids.js";
import type { RelayObserver } from "./observer.js";
import type { OutboxRecord, OutboxStore, Sql } from "./ports.js";

export interface PublishOptions {
  /** Override the event's ordering key. */
  key?: string | null;
  headers?: Record<string, string>;
  /** Drop this publish if one with the same dedupe key already exists. */
  dedupeKey?: string;
  /** Deliver no earlier than this many milliseconds from now. */
  delayMs?: number;
  occurredAt?: Date;
}

export interface PublishItem<E extends EventDefinition = EventDefinition> extends PublishOptions {
  event: E;
  payload: InputOf<E>;
}

export interface PublishResult<P = unknown> {
  envelope: Envelope<P>;
  /** True when the dedupe key matched an earlier publish and nothing was written. */
  deduplicated: boolean;
}

export interface OutboxOptions {
  store: OutboxStore;
  /** Extra headers for every message, e.g. the current trace context. */
  headers?: () => Record<string, string>;
  observer?: RelayObserver;
  now?: () => number;
}

/**
 * The producer side. Call `publish` with the transaction that changes your
 * data; the message exists if and only if that transaction commits.
 *
 *   await prisma.$transaction(async (tx) => {
 *     await tx.order.update({ where: { id }, data: { status: "PAID" } });
 *     await outbox.publish(prismaSql(tx), OrderPaid, { orderId: id, amountPaise });
 *   });
 */
export class Outbox {
  readonly #store: OutboxStore;
  readonly #headers: () => Record<string, string>;
  readonly #observer: RelayObserver;
  readonly #now: () => number;

  constructor(options: OutboxOptions) {
    this.#store = options.store;
    this.#headers = options.headers ?? (() => ({}));
    this.#observer = options.observer ?? {};
    this.#now = options.now ?? Date.now;
  }

  async publish<E extends EventDefinition>(
    tx: Sql,
    event: E,
    payload: InputOf<E>,
    options: PublishOptions = {},
  ): Promise<PublishResult<PayloadOf<E>>> {
    const [result] = await this.publishMany(tx, [{ event, payload, ...options }]);
    return result as PublishResult<PayloadOf<E>>;
  }

  /** Validate everything first, then write in one statement: all or nothing. */
  async publishMany(tx: Sql, items: readonly PublishItem[]): Promise<PublishResult[]> {
    const now = this.#now();
    const ambient = this.#headers();
    const records: OutboxRecord[] = items.map((item) => {
      const payload = item.event.parse(item.payload);
      const envelope: Envelope = {
        id: uuidv7(now),
        type: item.event.type,
        key: item.key !== undefined ? item.key : item.event.keyOf(payload),
        payload,
        headers: { ...ambient, ...item.headers },
        occurredAt: (item.occurredAt ?? new Date(now)).toISOString(),
      };
      return {
        envelope,
        dedupeKey: item.dedupeKey ?? null,
        availableAt: new Date(now + Math.max(0, item.delayMs ?? 0)),
      };
    });
    if (records.length === 0) return [];
    const { duplicates } = await this.#store.insert(tx, records);
    const dropped = new Set(duplicates);
    return records.map(({ envelope }) => {
      const deduplicated = dropped.has(envelope.id);
      if (deduplicated) this.#observer.publishDeduplicated?.(envelope);
      else this.#observer.published?.(envelope);
      return { envelope, deduplicated };
    });
  }
}
