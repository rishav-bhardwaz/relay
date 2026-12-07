/**
 * The whole path, on real infrastructure: one Postgres outbox, a Router that
 * sends `order.*` to SQS FIFO and `partner.*` to a signed webhook, and a
 * Postgres inbox at the far end of each.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import {
  CreateQueueCommand,
  DeleteQueueCommand,
  ListQueuesCommand,
  SQSClient,
} from "@aws-sdk/client-sqs";
import {
  Consumer,
  defineEvent,
  Outbox,
  RelayWorker,
  RetryPolicy,
  Router,
} from "@rishav-bhardwaz/relay-core";
import {
  migrate,
  PostgresInbox,
  PostgresOutboxStore,
  pgSql,
  pgTransaction,
} from "@rishav-bhardwaz/relay-postgres";
import { SqsConsumer, SqsTransport } from "@rishav-bhardwaz/relay-sqs";
import { generateSecret, receiveWebhook, WebhookTransport } from "@rishav-bhardwaz/relay-webhook";
import pg from "pg";
import { z } from "zod";

const pgUrl = process.env.RELAY_TEST_PG_URL!;
const sqs = new SQSClient({
  endpoint: process.env.RELAY_TEST_SQS_ENDPOINT,
  region: "us-east-1",
  credentials: { accessKeyId: "test", secretAccessKey: "test" },
});
const available =
  (await new pg.Client({ connectionString: pgUrl, connectionTimeoutMillis: 1_500 })
    .connect()
    .then(async (c) => {
      await c.end();
      return true;
    })
    .catch(() => false)) &&
  (await sqs
    .send(new ListQueuesCommand({}), { abortSignal: AbortSignal.timeout(2_000) })
    .then(() => true)
    .catch(() => false));

const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number() }),
  {
    key: (p) => p.orderId,
  },
);
const OrderRefunded = defineEvent("order.refunded", 1, z.object({ orderId: z.string() }), {
  key: (p) => p.orderId,
});
const PartnerNotified = defineEvent("partner.notified", 1, z.object({ orderId: z.string() }));

describe.skipIf(!available)("end to end", () => {
  const schema = `e2e_${randomBytes(4).toString("hex")}`;
  const pool = new pg.Pool({ connectionString: pgUrl, max: 10 });
  const transaction = pgTransaction(pool);
  const store = new PostgresOutboxStore({ sql: pgSql(pool), schema });
  const outbox = new Outbox({ store });
  const secret = generateSecret();
  let queueUrl = "";
  let server: ReturnType<typeof Bun.serve>;
  const timeline: string[] = [];

  const ledger = new Consumer({ name: "ledger", inbox: new PostgresInbox({ schema }), transaction })
    .on(OrderPaid, (p) => {
      timeline.push(`paid:${p.orderId}`);
    })
    .on(OrderRefunded, (p) => {
      timeline.push(`refunded:${p.orderId}`);
    });
  const partner = new Consumer({
    name: "partner",
    inbox: new PostgresInbox({ schema }),
    transaction,
  }).on(PartnerNotified, (p) => {
    timeline.push(`partner:${p.orderId}`);
  });

  beforeAll(async () => {
    await migrate(transaction, schema);
    ({ QueueUrl: queueUrl = "" } = await sqs.send(
      new CreateQueueCommand({ QueueName: `${schema}.fifo`, Attributes: { FifoQueue: "true" } }),
    ));
    let first = true;
    server = Bun.serve({
      port: 0,
      async fetch(request) {
        // The partner's first response is a 503: the delivery must be retried.
        if (first) {
          first = false;
          return new Response(null, { status: 503 });
        }
        const envelope = receiveWebhook(await request.text(), request.headers, [secret]);
        await partner.handle(envelope);
        return new Response(null, { status: 204 });
      },
    });
  });
  afterAll(async () => {
    server?.stop(true);
    if (queueUrl) await sqs.send(new DeleteQueueCommand({ QueueUrl: queueUrl }));
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await pool.end();
  });

  test("postgres outbox -> SQS FIFO and webhook -> postgres inbox, exactly once, in order", async () => {
    await transaction(async (tx) => {
      await outbox.publish(tx, OrderPaid, { orderId: "o-1", amountPaise: 49_900 });
      await outbox.publish(tx, OrderRefunded, { orderId: "o-1" });
      await outbox.publish(tx, PartnerNotified, { orderId: "o-1" });
    });

    const router = new Router({
      "order.*": new SqsTransport({ client: sqs, queueUrl }),
      "partner.*": new WebhookTransport({
        endpoint: () => ({ url: `http://localhost:${server.port}/hooks`, secrets: [secret] }),
      }),
    });
    const retry = new RetryPolicy({ baseDelayMs: 100, maxDelayMs: 500 });
    const worker = new RelayWorker({ store, transport: router, idleMs: 50, retry });
    const source = new SqsConsumer({ client: sqs, queueUrl, consumer: ledger, waitTimeSeconds: 1 });
    worker.start();
    source.start();

    const deadline = Date.now() + 20_000;
    while (timeline.length < 3 && Date.now() < deadline) await Bun.sleep(100);
    await worker.stop();
    await source.stop();

    expect(timeline.filter((t) => t.endsWith("o-1"))).toHaveLength(3);
    expect(timeline.indexOf("paid:o-1")).toBeLessThan(timeline.indexOf("refunded:o-1"));
    expect(timeline).toContain("partner:o-1");
    expect(await store.stats()).toMatchObject({ pending: 0, dead: 0 });
  }, 30_000);
});
