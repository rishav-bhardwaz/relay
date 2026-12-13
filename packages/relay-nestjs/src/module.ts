import { type DynamicModule, Module, type Provider } from "@nestjs/common";
import { DiscoveryModule } from "@nestjs/core";
import { Outbox } from "@rishav-bhardwaz/relay-core";
import { RelayHealth } from "./health.js";
import { createConsumer, createWorker, RelayLifecycle } from "./lifecycle.js";
import type { RelayModuleAsyncOptions, RelayModuleOptions } from "./options.js";
import { RELAY_CONSUMER, RELAY_OPTIONS, RELAY_WORKER } from "./tokens.js";

const derived: Provider[] = [
  {
    provide: Outbox,
    inject: [RELAY_OPTIONS],
    useFactory: (o: RelayModuleOptions) =>
      new Outbox({ ...o.outbox, store: o.store, ...(o.observer ? { observer: o.observer } : {}) }),
  },
  { provide: RELAY_WORKER, inject: [RELAY_OPTIONS], useFactory: createWorker },
  { provide: RELAY_CONSUMER, inject: [RELAY_OPTIONS], useFactory: createConsumer },
  RelayLifecycle,
  RelayHealth,
];

const exported = [Outbox, RELAY_WORKER, RELAY_CONSUMER, RelayHealth];

/**
 * Global: register once in the root module, inject `Outbox` anywhere.
 *
 *   RelayModule.forRootAsync({
 *     inject: [PrismaService, SqsTransport],
 *     useFactory: (prisma, sqs) => ({
 *       store: new PostgresOutboxStore({ sql: prismaSql(prisma) }),
 *       transaction: prismaTransaction(prisma),
 *       worker: { transport: sqs },
 *     }),
 *   })
 */
@Module({})
// biome-ignore lint/complexity/noStaticOnlyClass: Nest dynamic modules are classes with static forRoot/forRootAsync.
export class RelayModule {
  static forRoot(options: RelayModuleOptions): DynamicModule {
    return {
      module: RelayModule,
      global: true,
      imports: [DiscoveryModule],
      providers: [{ provide: RELAY_OPTIONS, useValue: options }, ...derived],
      exports: exported,
    };
  }

  static forRootAsync(options: RelayModuleAsyncOptions): DynamicModule {
    return {
      module: RelayModule,
      global: true,
      imports: [DiscoveryModule, ...((options.imports ?? []) as DynamicModule[])],
      providers: [
        {
          provide: RELAY_OPTIONS,
          inject: (options.inject ?? []) as never[],
          useFactory: options.useFactory,
        },
        ...derived,
      ],
      exports: exported,
    };
  }
}
