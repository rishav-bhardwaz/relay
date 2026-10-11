import { decodeEnvelope, type Envelope } from "./envelope.js";
import { UnknownEventError } from "./errors.js";
import type { EventDefinition, PayloadOf } from "./events.js";
import type { RelayObserver } from "./observer.js";
import type { InboxStore, Sql, Transactor } from "./ports.js";

export interface HandlerContext {
  /** The transaction the inbox row is written in: do your writes here. */
  tx: Sql;
  envelope: Envelope;
  consumer: string;
}

export type Handler<E extends EventDefinition> = (
  payload: PayloadOf<E>,
  context: HandlerContext,
) => unknown | Promise<unknown>;

export type ConsumeOutcome = "processed" | "duplicate" | "ignored";

/** Wraps every handled message - tracing, logging, timing. Call `next` once. */
export type ConsumeMiddleware = (
  envelope: Envelope,
  next: () => Promise<ConsumeOutcome>,
) => Promise<ConsumeOutcome>;

export interface ConsumerOptions {
  /** Stable name: inbox rows are keyed by it. Renaming it forgets history. */
  name: string;
  inbox: InboxStore;
  transaction: Transactor;
  /** What to do with a type this consumer has no handler for. Default: reject. */
  unknownEvents?: "reject" | "ignore";
  middleware?: readonly ConsumeMiddleware[];
  observer?: RelayObserver;
  now?: () => number;
}

interface Registration {
  event: EventDefinition;
  handler: Handler<EventDefinition>;
}

/**
 * The receiving side. Transports deliver at least once; `handle` turns that
 * into exactly-once effects by recording the message id in the same
 * transaction as the handler's writes.
 */
export class Consumer {
  readonly name: string;
  readonly #inbox: InboxStore;
  readonly #transaction: Transactor;
  readonly #unknown: "reject" | "ignore";
  readonly #middleware: readonly ConsumeMiddleware[];
  readonly #observer: RelayObserver;
  readonly #now: () => number;
  readonly #handlers = new Map<string, Registration>();

  constructor(options: ConsumerOptions) {
    if (!options.name.trim()) throw new TypeError("a consumer needs a name");
    this.name = options.name;
    this.#inbox = options.inbox;
    this.#transaction = options.transaction;
    this.#unknown = options.unknownEvents ?? "reject";
    this.#middleware = options.middleware ?? [];
    this.#observer = options.observer ?? {};
    this.#now = options.now ?? Date.now;
  }

  on<E extends EventDefinition>(event: E, handler: Handler<E>): this {
    if (this.#handlers.has(event.type)) {
      throw new TypeError(`${this.name} already handles ${event.type}`);
    }
    this.#handlers.set(event.type, { event, handler: handler as Handler<EventDefinition> });
    return this;
  }

  handles(type: string): boolean {
    return this.#handlers.has(type);
  }

  get types(): string[] {
    return [...this.#handlers.keys()];
  }

  /**
   * Process one message. Resolves with what happened; rejects when the
   * handler failed (the transport should redeliver) or the message can never
   * succeed (`isPermanent(error)` - route it to a dead-letter queue).
   */
  async handle(message: Envelope | string | Uint8Array): Promise<ConsumeOutcome> {
    const envelope =
      typeof message === "string" || message instanceof Uint8Array
        ? decodeEnvelope(message)
        : message;
    const run = () => this.#process(envelope);
    const chain = this.#middleware.reduceRight<() => Promise<ConsumeOutcome>>(
      (next, middleware) => () => middleware(envelope, next),
      run,
    );
    return chain();
  }

  async #process(envelope: Envelope): Promise<ConsumeOutcome> {
    const registration = this.#handlers.get(envelope.type);
    if (!registration) {
      if (this.#unknown === "ignore") return "ignored";
      const error = new UnknownEventError(envelope.type);
      this.#observer.consumeFailed?.(envelope, this.name, error);
      throw error;
    }
    const started = this.#now();
    try {
      const payload = registration.event.parse(envelope.payload);
      const outcome = await this.#transaction(async (tx) => {
        const first = await this.#inbox.record(tx, this.name, envelope);
        if (!first) return "duplicate" as const;
        await registration.handler(payload, { tx, envelope, consumer: this.name });
        return "processed" as const;
      });
      if (outcome === "duplicate") this.#observer.duplicateSkipped?.(envelope, this.name);
      else this.#observer.consumed?.(envelope, this.name, this.#now() - started);
      return outcome;
    } catch (error) {
      this.#observer.consumeFailed?.(envelope, this.name, error);
      throw error;
    }
  }
}
