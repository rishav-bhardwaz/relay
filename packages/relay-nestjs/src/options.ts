import type {
  Consumer,
  ConsumerOptions,
  InboxStore,
  OutboxOptions,
  OutboxStore,
  RelayObserver,
  RelayWorkerOptions,
  Transactor,
} from "@rishav-bhardwaz/relay-core";

/** Something with a start/stop lifecycle that feeds the consumer: SqsConsumer, a BullMQ Worker adapter... */
export interface InboundSource {
  start(): void | Promise<void>;
  stop(): Promise<void>;
}

export interface RelayModuleOptions {
  store: OutboxStore;
  transaction: Transactor;
  observer?: RelayObserver;
  outbox?: Omit<OutboxOptions, "store" | "observer">;
  /**
   * Run a relay worker in this process. Leave it out in processes that only
   * publish (or run the worker elsewhere, e.g. a dedicated deployment).
   */
  worker?: Omit<RelayWorkerOptions, "store" | "observer">;
  /** Receive side: needed when any provider has @OnRelayEvent handlers. */
  consumer?: Omit<ConsumerOptions, "inbox" | "transaction" | "observer"> & { inbox: InboxStore };
  /** Started after handlers are registered, stopped before the worker on shutdown. */
  sources?: (consumer: Consumer) => InboundSource[];
  /** Health thresholds. Default: degraded past 60 s of lag, down past 600 s. */
  health?: { degradedLagSeconds?: number; downLagSeconds?: number };
}

export interface RelayModuleAsyncOptions {
  imports?: unknown[];
  inject?: unknown[];
  useFactory: (...args: never[]) => RelayModuleOptions | Promise<RelayModuleOptions>;
}
