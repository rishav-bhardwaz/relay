import { randomUUID } from "node:crypto";
import type { Envelope } from "./envelope.js";
import { errorMessage } from "./errors.js";
import { uuidv7Time } from "./ids.js";
import type { RelayObserver } from "./observer.js";
import type { ClaimedMessage, OutboxStore, SendResult, Transport, Waker } from "./ports.js";
import { RetryPolicy } from "./retry.js";
import { Router } from "./router.js";
import { sleep } from "./sleep.js";

export interface RelayWorkerOptions {
  store: OutboxStore;
  /** One transport for everything, or a Router. */
  transport: Transport | Router;
  retry?: RetryPolicy;
  /** Messages per claim. */
  batchSize?: number;
  /**
   * How long a claim is held. Must exceed the slowest send: a worker that
   * outlives its lease may see its messages delivered again by another worker
   * (consumers dedupe, so that costs work, not correctness).
   */
  leaseMs?: number;
  /** Poll interval when idle and no waker fires. */
  idleMs?: number;
  /** Back-off after the store itself fails (database down). */
  errorBackoffMs?: number;
  waker?: Waker;
  observer?: RelayObserver;
  workerId?: string;
  now?: () => number;
}

/**
 * Moves committed outbox rows to their transport. Run one or many: workers
 * coordinate only through row leases, so scaling out needs no configuration.
 */
export class RelayWorker {
  readonly id: string;
  readonly #store: OutboxStore;
  readonly #router: Router;
  readonly #retry: RetryPolicy;
  readonly #batchSize: number;
  readonly #leaseMs: number;
  readonly #idleMs: number;
  readonly #errorBackoffMs: number;
  readonly #waker: Waker | undefined;
  readonly #observer: RelayObserver;
  readonly #now: () => number;
  #abort: AbortController | null = null;
  #loop: Promise<void> | null = null;

  constructor(options: RelayWorkerOptions) {
    this.id = options.workerId ?? `relay-${randomUUID().slice(0, 8)}`;
    this.#store = options.store;
    this.#router =
      options.transport instanceof Router ? options.transport : new Router(options.transport);
    this.#retry = options.retry ?? new RetryPolicy();
    this.#batchSize = options.batchSize ?? 100;
    this.#leaseMs = options.leaseMs ?? 30_000;
    this.#idleMs = options.idleMs ?? 1_000;
    this.#errorBackoffMs = options.errorBackoffMs ?? 5_000;
    this.#waker = options.waker;
    this.#observer = options.observer ?? {};
    this.#now = options.now ?? Date.now;
  }

  get running(): boolean {
    return this.#loop !== null;
  }

  start(): void {
    if (this.#loop) return;
    const abort = new AbortController();
    this.#abort = abort;
    this.#loop = this.#run(abort.signal).finally(() => {
      this.#loop = null;
    });
  }

  /** Finish the batch in hand, then stop. Safe to call twice. */
  async stop(): Promise<void> {
    this.#abort?.abort();
    await this.#loop;
    this.#abort = null;
  }

  /**
   * One claim-send-settle cycle. Returns how many messages it handled. Use it
   * directly to drive relay from a cron or a Lambda instead of `start()`.
   */
  async tick(): Promise<number> {
    const claimed = await this.#store.claim(this.id, this.#batchSize, this.#leaseMs);
    if (claimed.length === 0) return 0;

    const byTransport = new Map<Transport, ClaimedMessage[]>();
    const unroutable: ClaimedMessage[] = [];
    for (const message of claimed) {
      const transport = this.#router.route(message.envelope);
      if (!transport) unroutable.push(message);
      else byTransport.set(transport, [...(byTransport.get(transport) ?? []), message]);
    }

    const settled: Promise<void>[] = unroutable.map((m) =>
      this.#settleFailure(m, `no transport routes ${m.envelope.type}`, true),
    );
    for (const [transport, messages] of byTransport) {
      settled.push(this.#deliver(transport, messages));
    }
    await Promise.all(settled);
    return claimed.length;
  }

  async #deliver(transport: Transport, messages: ClaimedMessage[]): Promise<void> {
    let results: SendResult[];
    try {
      results = await transport.send(messages.map((m) => m.envelope));
    } catch (error) {
      const reason = `${transport.name}: ${errorMessage(error)}`;
      await Promise.all(messages.map((m) => this.#settleFailure(m, reason, false)));
      return;
    }
    const byId = new Map(results.map((r) => [r.id, r]));
    const delivered: ClaimedMessage[] = [];
    const failures: Promise<void>[] = [];
    for (const message of messages) {
      const result = byId.get(message.envelope.id);
      if (result?.ok) delivered.push(message);
      else {
        const reason = result ? result.error : `${transport.name} returned no result`;
        failures.push(this.#settleFailure(message, reason, result?.permanent === true));
      }
    }
    if (delivered.length > 0) {
      await this.#store.complete(
        this.id,
        delivered.map((m) => m.envelope.id),
      );
      const now = this.#now();
      for (const m of delivered) {
        this.#observer.delivered?.(
          m.envelope,
          m.attempt,
          now - uuidv7Time(m.envelope.id).getTime(),
        );
      }
    }
    await Promise.all(failures);
  }

  async #settleFailure(message: ClaimedMessage, error: string, permanent: boolean): Promise<void> {
    const delay = permanent ? null : this.#retry.delayAfter(message.attempt);
    const envelope: Envelope = message.envelope;
    if (delay === null) {
      await this.#store.fail(this.id, envelope.id, error, null);
      this.#observer.deadLettered?.(envelope, message.attempt, error);
    } else {
      await this.#store.fail(this.id, envelope.id, error, new Date(this.#now() + delay));
      this.#observer.retryScheduled?.(envelope, message.attempt, error, delay);
    }
  }

  async #run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      let handled = 0;
      try {
        handled = await this.tick();
      } catch (error) {
        this.#observer.error?.(error, "relay worker tick");
        await sleep(this.#errorBackoffMs, signal);
        continue;
      }
      if (handled > 0) continue; // more may be due right now (e.g. the next message of a key)
      if (this.#waker) await this.#waker.wait(this.#idleMs, signal);
      else await sleep(this.#idleMs, signal);
    }
  }
}
