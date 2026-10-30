import { afterAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import {
  Consumer,
  defineEvent,
  type Envelope,
  PermanentError,
  uuidv7,
} from "@rishav-bhardwaz/relay-core";
import { MemoryInbox, memoryTransaction } from "@rishav-bhardwaz/relay-core/testing";
import { Queue, QueueEvents } from "bullmq";
import { Redis } from "ioredis";
import { z } from "zod";
import { BullMqTransport } from "../src/transport.ts";
import { createBullMqConsumer } from "../src/worker.ts";

const url = new URL(process.env.RELAY_TEST_REDIS_URL!);
const connection = { host: url.hostname, port: Number(url.port), maxRetriesPerRequest: null };

async function redisAvailable(): Promise<boolean> {
  const redis = new Redis({
    ...connection,
    lazyConnect: true,
    connectTimeout: 1_500,
    retryStrategy: () => null,
  });
  try {
    await redis.connect();
    await redis.ping();
    return true;
  } catch {
    console.warn(`[relay] Redis not reachable at ${url} - run \`bun run infra:up\``);
    return false;
  } finally {
    redis.disconnect();
  }
}

const available = await redisAvailable();

const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }));
const envelope = (orderId: string): Envelope => ({
  id: uuidv7(),
  type: OrderPaid.type,
  key: orderId,
  payload: { orderId },
  headers: {},
  occurredAt: new Date().toISOString(),
});

describe.skipIf(!available)("BullMQ", () => {
  const queues: Queue[] = [];
  const closers: (() => Promise<unknown>)[] = [];
  const makeQueue = () => {
    const queue = new Queue(`relay-${randomBytes(4).toString("hex")}`, { connection });
    queues.push(queue);
    return queue;
  };
  afterAll(async () => {
    for (const close of closers) await close();
    for (const queue of queues) {
      if (queue.closing) continue; // a test closed it on purpose
      await queue.obliterate({ force: true });
      await queue.close();
    }
  });

  test("enqueues each envelope with its id as the job id; a resend is a no-op", async () => {
    const queue = makeQueue();
    const transport = new BullMqTransport({ queue });
    const e = envelope("o-1");
    expect(await transport.send([e, envelope("o-2")])).toEqual([
      { id: e.id, ok: true },
      { id: expect.any(String), ok: true },
    ]);
    await transport.send([e]);
    expect(await queue.getJobCountByTypes("waiting")).toBe(2);
    const job = await queue.getJob(e.id);
    expect(job?.name).toBe("order.paid@v1");
    expect(job?.data).toEqual(e);
    expect(job?.opts.attempts).toBe(8);
  });

  test("a closed queue fails the batch retryably", async () => {
    const queue = makeQueue();
    await queue.close();
    const [result] = await new BullMqTransport({ queue }).send([envelope("o-1")]);
    expect(result).toMatchObject({ ok: false });
  });

  test("the worker runs the consumer, dedupes, retries and fails poison fast", async () => {
    const queue = makeQueue();
    const events = new QueueEvents(queue.name, { connection });
    closers.push(() => events.close());
    await events.waitUntilReady();
    const handled: string[] = [];
    let flaky = 0;
    const consumer = new Consumer({
      name: "test",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
    }).on(OrderPaid, (p) => {
      if (p.orderId === "flaky" && flaky++ === 0) throw new Error("try again");
      if (p.orderId === "poison") throw new PermanentError("never");
      handled.push(p.orderId);
    });
    const worker = createBullMqConsumer({
      queueName: queue.name,
      connection,
      consumer,
      concurrency: 4,
    });
    closers.push(() => worker.close());

    const ok = envelope("ok");
    const transport = new BullMqTransport({
      queue,
      jobOptions: { backoff: { type: "fixed", delay: 50 } },
    });
    const done = new Map<string, string>();
    const settled = new Promise<void>((resolve) => {
      const note = (id: string, state: string) => {
        done.set(id, state);
        if (done.size === 4) resolve();
      };
      events.on("completed", ({ jobId }) => note(jobId, "completed"));
      events.on("failed", ({ jobId }) => note(jobId, "failed"));
    });
    const flakyEnvelope = envelope("flaky");
    const poison = envelope("poison");
    const duplicate = { ...ok, id: ok.id }; // same message, delivered again under another job id
    await transport.send([ok, flakyEnvelope, poison]);
    await queue.add(duplicate.type, duplicate, { jobId: `${ok.id}-again` });
    await settled;

    expect(handled.sort()).toEqual(["flaky", "ok"]);
    expect(done.get(poison.id)).toBe("failed");
    const poisonJob = await queue.getJob(poison.id);
    expect(poisonJob?.attemptsMade).toBe(1);
    expect((await queue.getJob(flakyEnvelope.id))?.attemptsMade).toBe(2);
    expect(await (await queue.getJob(`${ok.id}-again`))?.returnvalue).toBe("duplicate");
  });
});
