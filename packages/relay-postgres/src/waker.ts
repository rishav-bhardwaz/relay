import { sleep, type Waker } from "@rishav-bhardwaz/relay-core";
import { notifyChannel } from "./schema.js";

/** A dedicated connection that can LISTEN - a `pg` Client fits. */
export interface ListenConnection {
  query(text: string): Promise<unknown>;
  on(event: "notification", listener: (message: { channel: string }) => void): unknown;
  on(event: "error", listener: (error: Error) => void): unknown;
  end(): Promise<void>;
}

export interface PgNotifyWakerOptions {
  /** Open a new, unpooled connection. Called again after a connection drops. */
  connect: () => Promise<ListenConnection>;
  schema?: string;
  reconnectDelayMs?: number;
  onError?: (error: unknown) => void;
}

/**
 * Wakes idle workers the moment an outbox insert commits, so delivery latency
 * is network latency rather than the poll interval. Losing the connection only
 * degrades to polling; it reconnects in the background.
 */
export class PgNotifyWaker implements Waker {
  readonly #options: PgNotifyWakerOptions;
  readonly #channel: string;
  readonly #waiters = new Set<() => void>();
  readonly #closed = new AbortController();
  #signalled = false;
  #connection: ListenConnection | null = null;
  #running: Promise<void> | null = null;

  constructor(options: PgNotifyWakerOptions) {
    this.#options = options;
    this.#channel = notifyChannel(options.schema ?? "relay");
  }

  /** Connect and LISTEN. Resolves once listening (or after the first failure). */
  async start(): Promise<void> {
    if (this.#running) return;
    let ready!: () => void;
    const listening = new Promise<void>((resolve) => (ready = resolve));
    this.#running = this.#keepListening(ready);
    await listening;
  }

  get listening(): boolean {
    return this.#connection !== null;
  }

  wait(ms: number, signal: AbortSignal): Promise<void> {
    if (this.#signalled) {
      this.#signalled = false;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const inner = new AbortController();
      const wake = () => inner.abort();
      this.#waiters.add(wake);
      signal.addEventListener("abort", wake, { once: true });
      sleep(ms, inner.signal).then(() => {
        this.#waiters.delete(wake);
        signal.removeEventListener("abort", wake);
        resolve();
      });
    });
  }

  async close(): Promise<void> {
    this.#closed.abort();
    const connection = this.#connection;
    this.#connection = null;
    await connection?.end().catch(() => {});
    for (const wake of this.#waiters) wake();
    await this.#running;
  }

  #notify(): void {
    if (this.#waiters.size === 0) {
      this.#signalled = true; // the next wait returns at once
      return;
    }
    for (const wake of this.#waiters) wake();
  }

  async #keepListening(ready: () => void): Promise<void> {
    const closed = this.#closed.signal;
    while (!closed.aborted) {
      try {
        const connection = await this.#options.connect();
        const lost = new Promise<void>((resolve) => {
          connection.on("error", (error) => {
            this.#options.onError?.(error);
            resolve();
          });
        });
        connection.on("notification", (message) => {
          if (message.channel === this.#channel) this.#notify();
        });
        await connection.query(`LISTEN "${this.#channel}"`);
        this.#connection = connection;
        this.#notify(); // anything committed while we were deaf is due now
        ready();
        await Promise.race([lost, new Promise((r) => closed.addEventListener("abort", r))]);
        this.#connection = null;
        await connection.end().catch(() => {});
      } catch (error) {
        this.#options.onError?.(error);
        ready();
      }
      await sleep(this.#options.reconnectDelayMs ?? 1_000, closed);
    }
  }
}
