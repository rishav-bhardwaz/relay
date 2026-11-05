import {
  type BeforeApplicationShutdown,
  Inject,
  Injectable,
  Logger,
  type OnApplicationBootstrap,
} from "@nestjs/common";
import { DiscoveryService, MetadataScanner, Reflector } from "@nestjs/core";
import { Consumer, type EventDefinition, RelayWorker } from "@rishav-bhardwaz/relay-core";
import type { InboundSource, RelayModuleOptions } from "./options.js";
import { RELAY_CONSUMER, RELAY_HANDLER, RELAY_OPTIONS, RELAY_WORKER } from "./tokens.js";

/**
 * Wires handlers at bootstrap and tears down in the right order at shutdown:
 * stop taking new messages (sources), then finish outbound work (worker).
 * Enable Nest's shutdown hooks (`app.enableShutdownHooks()`) so SIGTERM gets here.
 */
@Injectable()
export class RelayLifecycle implements OnApplicationBootstrap, BeforeApplicationShutdown {
  readonly #logger = new Logger("Relay");
  #sources: InboundSource[] = [];

  constructor(
    @Inject(RELAY_OPTIONS) private readonly options: RelayModuleOptions,
    @Inject(RELAY_WORKER) private readonly worker: RelayWorker | null,
    @Inject(RELAY_CONSUMER) private readonly consumer: Consumer | null,
    @Inject(DiscoveryService) private readonly discovery: DiscoveryService,
    @Inject(MetadataScanner) private readonly scanner: MetadataScanner,
    @Inject(Reflector) private readonly reflector: Reflector,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    const handlers = this.#discoverHandlers();
    if (handlers > 0 && !this.consumer) {
      throw new Error("@OnRelayEvent handlers found but RelayModule has no `consumer` configured");
    }
    if (this.consumer && this.options.sources) {
      this.#sources = this.options.sources(this.consumer);
      for (const source of this.#sources) await source.start();
    }
    this.worker?.start();
    this.#logger.log(
      `ready: ${handlers} handler(s), ${this.#sources.length} source(s), worker ${this.worker ? this.worker.id : "off"}`,
    );
  }

  async beforeApplicationShutdown(): Promise<void> {
    await Promise.all(this.#sources.map((s) => s.stop()));
    await this.worker?.stop();
  }

  #discoverHandlers(): number {
    let count = 0;
    for (const wrapper of this.discovery.getProviders()) {
      const instance = wrapper.instance as Record<string, unknown> | undefined;
      if (!instance || typeof instance !== "object" || wrapper.isNotMetatype) continue;
      const prototype = Object.getPrototypeOf(instance);
      for (const name of this.scanner.getAllMethodNames(prototype)) {
        const method = instance[name] as (...args: unknown[]) => unknown;
        const event = this.reflector.get<EventDefinition | undefined>(RELAY_HANDLER, method);
        if (!event) continue;
        this.consumer?.on(event, (payload, context) => method.call(instance, payload, context));
        count += 1;
      }
    }
    return count;
  }
}

export function createWorker(options: RelayModuleOptions): RelayWorker | null {
  if (!options.worker) return null;
  return new RelayWorker({
    ...options.worker,
    store: options.store,
    ...(options.observer ? { observer: options.observer } : {}),
  });
}

export function createConsumer(options: RelayModuleOptions): Consumer | null {
  if (!options.consumer) return null;
  return new Consumer({
    ...options.consumer,
    transaction: options.transaction,
    ...(options.observer ? { observer: options.observer } : {}),
  });
}
