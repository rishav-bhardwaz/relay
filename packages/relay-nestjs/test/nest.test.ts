import "reflect-metadata";
import { describe, expect, test } from "bun:test";
import { Inject, Injectable, Module } from "@nestjs/common";
import { Test } from "@nestjs/testing";
import {
  type Consumer,
  defineEvent,
  type HandlerContext,
  Outbox,
  type PayloadOf,
  type RelayWorker,
} from "@rishav-bhardwaz/relay-core";
import {
  MemoryInbox,
  MemoryOutboxStore,
  MemoryTransport,
  memoryTransaction,
} from "@rishav-bhardwaz/relay-core/testing";
import { z } from "zod";
import { InjectRelayConsumer, InjectRelayWorker, OnRelayEvent } from "../src/decorators.ts";
import { RelayHealth } from "../src/health.ts";
import { RelayModule } from "../src/module.ts";
import type { RelayModuleOptions } from "../src/options.ts";

const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }), {
  key: (p) => p.orderId,
});

@Injectable()
class Orders {
  constructor(@Inject(Outbox) private readonly outbox: Outbox) {}
  pay(orderId: string) {
    return memoryTransaction((tx) => this.outbox.publish(tx, OrderPaid, { orderId }));
  }
}

@Injectable()
class Receipts {
  readonly sent: string[] = [];
  @OnRelayEvent(OrderPaid)
  async send(payload: PayloadOf<typeof OrderPaid>, { consumer }: HandlerContext) {
    this.sent.push(`${consumer}:${payload.orderId}`);
  }
}

@Injectable()
class Probe {
  constructor(
    @InjectRelayWorker() readonly worker: RelayWorker | null,
    @InjectRelayConsumer() readonly consumer: Consumer | null,
  ) {}
}

function options(overrides: Partial<RelayModuleOptions> = {}) {
  const store = new MemoryOutboxStore();
  const transport = new MemoryTransport();
  const base: RelayModuleOptions = {
    store,
    transaction: memoryTransaction,
    worker: { transport, idleMs: 5 },
    consumer: { name: "receipts", inbox: new MemoryInbox() },
    ...overrides,
  };
  return { store, transport, options: base };
}

async function boot(
  relay: ReturnType<typeof RelayModule.forRoot>,
  providers: unknown[] = [Orders, Receipts, Probe],
) {
  const ref = await Test.createTestingModule({
    imports: [relay],
    providers: providers as never[],
  }).compile();
  const app = ref.createNestApplication({ logger: false });
  await app.init();
  return app;
}

describe("RelayModule", () => {
  test("publish from a service, deliver with the managed worker, handle with @OnRelayEvent", async () => {
    const { transport, options: o } = options();
    const app = await boot(RelayModule.forRoot(o));
    const probe = app.get(Probe);
    expect(probe.worker?.running).toBe(true);

    await app.get(Orders).pay("o-1");
    const deadline = Date.now() + 2_000;
    while (transport.sent.length === 0 && Date.now() < deadline) await Bun.sleep(5);
    expect(transport.sent.map((e) => e.payload)).toEqual([{ orderId: "o-1" }]);

    const consumer = probe.consumer!;
    const [message] = transport.sent;
    expect(await consumer.handle(message!)).toBe("processed");
    expect(await consumer.handle(message!)).toBe("duplicate");
    expect(app.get(Receipts).sent).toEqual(["receipts:o-1"]);

    await app.close();
    expect(probe.worker?.running).toBe(false);
  });

  test("forRootAsync builds options from injected providers", async () => {
    const { options: o } = options();
    @Module({ providers: [{ provide: "CONFIG", useValue: o }], exports: ["CONFIG"] })
    class ConfigModule {}
    const app = await boot(
      RelayModule.forRootAsync({
        imports: [ConfigModule],
        inject: ["CONFIG"],
        useFactory: (c: RelayModuleOptions) => c,
      }),
    );
    expect(app.get(Probe).consumer?.types).toEqual(["order.paid@v1"]);
    await app.close();
  });

  test("a publish-only process runs no worker and no consumer", async () => {
    const { options: o } = options({ worker: undefined, consumer: undefined });
    const app = await boot(RelayModule.forRoot(o), [Orders, Probe]);
    expect(app.get(Probe).worker).toBeNull();
    expect(app.get(Probe).consumer).toBeNull();
    await app.get(Orders).pay("o-2");
    await app.close();
  });

  test("handlers without a consumer fail fast at bootstrap", async () => {
    const { options: o } = options({ consumer: undefined });
    await expect(boot(RelayModule.forRoot(o))).rejects.toThrow("no `consumer` configured");
  });

  test("sources start after handlers are registered and stop before the worker", async () => {
    const log: string[] = [];
    const { options: o } = options({
      sources: (consumer) => [
        {
          start: () => {
            log.push(`start with ${consumer.types.join(",")}`);
          },
          stop: async () => {
            log.push("stop source");
          },
        },
      ],
    });
    const app = await boot(RelayModule.forRoot(o));
    const worker = app.get(Probe).worker!;
    const stop = worker.stop.bind(worker);
    worker.stop = async () => {
      log.push("stop worker");
      await stop();
    };
    await app.close();
    expect(log).toEqual(["start with order.paid@v1", "stop source", "stop worker"]);
  });
});

describe("RelayHealth", () => {
  test("up, degraded and down by lag; down when the store is unreachable", async () => {
    const { store, options: o } = options({
      worker: undefined,
      consumer: undefined,
      health: { degradedLagSeconds: 30, downLagSeconds: 120 },
    });
    const app = await boot(RelayModule.forRoot(o), []);
    const health = app.get(RelayHealth);
    const lag = (seconds: number) => {
      store.stats = async () => ({
        pending: 1,
        oldestPendingSeconds: seconds,
        dead: 0,
        inFlight: 0,
      });
    };
    lag(5);
    expect((await health.check()).status).toBe("up");
    lag(45);
    expect(await health.check()).toMatchObject({ status: "degraded", reason: "outbox lag 45s" });
    lag(500);
    expect((await health.check()).status).toBe("down");
    store.stats = () => Promise.reject(new Error("ECONNREFUSED"));
    expect(await health.check()).toMatchObject({ status: "down", outbox: null });
    await app.close();
  });
});
