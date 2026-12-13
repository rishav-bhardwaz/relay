# relay

[![npm](https://img.shields.io/npm/v/@riszzav/relay?label=%40riszzav%2Frelay)](https://www.npmjs.com/package/@riszzav/relay)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Transactional outbox and idempotent inbox for TypeScript services on Postgres.

Publish an event **in the same transaction** as the data change it describes.
relay delivers it to SQS, BullMQ, webhooks or your own transport **at least
once**, and consumers apply it **exactly once** - no dual writes, no lost
events, no double side effects.

```ts
await prisma.$transaction(async (tx) => {
  await tx.order.update({ where: { id }, data: { status: "PAID" } });
  await outbox.publish(prismaSql(tx), OrderPaid, { orderId: id, amountPaise });
}); // both commit, or neither does
```

```ts
@OnRelayEvent(OrderPaid)
async sendReceipt(payload: PayloadOf<typeof OrderPaid>, { tx }: HandlerContext) {
  // runs once per event, however many times the broker delivers it
  await prismaClientOf<PrismaClient>(tx).receipt.create({ data: { orderId: payload.orderId } });
}
```

## Why

The usual code - `await db.save(order); await queue.send(event)` - loses the
event when the process dies between the two lines, and sends an event for a
change that never committed when the order is saved inside a transaction that
later rolls back. Retrying the send fixes neither, and consumers that see a
message twice (every broker redelivers) charge twice, email twice, count twice.

relay makes the event part of the transaction, then moves it with leases,
retries and per-key ordering, and gives consumers an inbox that turns
at-least-once delivery into exactly-once effects.

## Install

```bash
bun add @riszzav/relay zod      # or: npm install @riszzav/relay zod
```

One package; each integration is a subpath, and needs its library only if you
import it:

```ts
import { defineEvent, Outbox, RelayWorker } from "@riszzav/relay";
import { PostgresOutboxStore } from "@riszzav/relay/postgres"; // pg, or Prisma below
import { prismaSql, prismaTransaction } from "@riszzav/relay/prisma"; // @prisma/client
import { RelayModule, OnRelayEvent } from "@riszzav/relay/nestjs"; // @nestjs/core
import { SqsTransport } from "@riszzav/relay/sqs"; // @aws-sdk/client-sqs
```

Subpaths: `postgres`, `prisma`, `nestjs`, `sqs`, `bullmq`, `webhook`, `otel`,
`testing`. The `relay` CLI comes with it. Every part is also published on its
own, as below - [all packages on npm](https://www.npmjs.com/~riszzav).

## Packages

| package                                     | what it does                                                                                                        |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| [`relay-core`](packages/relay-core)         | typed, versioned events (zod), `Outbox`, `RelayWorker`, `Consumer`, `Router`, retry policy, in-memory test doubles  |
| [`relay-postgres`](packages/relay-postgres) | outbox and inbox tables, `SKIP LOCKED` claims, leases, `LISTEN/NOTIFY` wake-ups, migrations                         |
| [`relay-prisma`](packages/relay-prisma)     | run on Prisma 6/7 transactions; handlers write through the typed transaction client                                 |
| [`relay-sqs`](packages/relay-sqs)           | SQS transport (FIFO group per key), long-poll consumer, Lambda handler with partial batch failures                  |
| [`relay-bullmq`](packages/relay-bullmq)     | BullMQ transport (job id = message id) and processor                                                                |
| [`relay-webhook`](packages/relay-webhook)   | [Standard Webhooks](https://www.standardwebhooks.com) signing/verification, webhook transport with circuit breakers |
| [`relay-nestjs`](packages/relay-nestjs)     | `RelayModule`, `@OnRelayEvent`, lifecycle and health check                                                          |
| [`relay-otel`](packages/relay-otel)         | one trace from publish to handler; delivery, retry, lag metrics                                                     |
| [`relay-cli`](packages/relay-cli)           | `relay migrate`, `stats`, `dead list`, `dead replay`, `purge`, `sql`                                                |

## Guarantees

- **Atomic publish.** An event exists if and only if its transaction committed.
- **At-least-once delivery.** A committed event is retried (full-jitter
  exponential backoff) until the transport accepts it or it exhausts its
  attempts and becomes a dead letter you can inspect and replay.
- **Exactly-once effects.** A consumer records the message id in its inbox in
  the same transaction as the handler's writes. A redelivery finds the id and
  is skipped; a crashed handler rolls back both, so the retry runs again.
- **Per-key order.** Events with the same key are delivered in publish order;
  a key never has two events in flight. Different keys proceed in parallel. On
  SQS FIFO the key is the message group, so order holds end to end.
- **Horizontal scale.** Workers coordinate only through row leases - run as
  many as you like, in any process.

These are tested under failure: [`test/chaos.test.ts`](test/chaos.test.ts)
runs four workers and three consumers against Postgres with failing sends,
stalls past the lease, lost acks, crashing handlers, concurrent duplicate
deliveries, a worker killed mid-run and rolled-back transactions, and checks
every effect happened exactly once and in order. Property tests (fast-check)
cover ids, envelopes, retries and the worker's ordering contract.

## Quick start (NestJS + Prisma + SQS)

```bash
bun add @riszzav/relay zod @prisma/client @aws-sdk/client-sqs @nestjs/common @nestjs/core reflect-metadata
bunx relay migrate --url "$DATABASE_URL"     # or: bunx relay sql > prisma/migrations/.../migration.sql
```

```ts
// events.ts - shared by publisher and consumer
export const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number().int() }),
  { key: (p) => p.orderId },
);

// app.module.ts
RelayModule.forRootAsync({
  inject: [PrismaService],
  useFactory: (prisma: PrismaService) => ({
    store: new PostgresOutboxStore({ sql: prismaSql(prisma) }),
    transaction: prismaTransaction(prisma),
    worker: { transport: new SqsTransport({ client: sqs, queueUrl }) },
    consumer: { name: "receipts", inbox: new PostgresInbox() },
    sources: (consumer) => [new SqsConsumer({ client: sqs, queueUrl, consumer })],
  }),
});
```

A complete, runnable service is in [`examples/nest-prisma-orders`](examples/nest-prisma-orders);
CI runs it end to end.

## Operating it

```bash
relay stats                          # pending, lag, in flight, dead (exits 1 while dead letters exist)
relay dead list --type order.paid@v1
relay dead replay --type order.paid@v1 --dry-run
relay purge --delivered 7d --inbox 14d
```

Alert on **lag** (`relay.outbox.lag`, the age of the oldest due message): it
covers a stopped worker, a broken transport and a backlog in one number.
`RelayHealth` in the NestJS module reports the same for readiness probes.

## Stability

relay follows semantic versioning from 1.0. The public API is what each
package's entry points export - [`test/api.test.ts`](test/api.test.ts) pins it,
so a removal or rename fails CI and needs a major release. Also covered:

- **The database schema.** Migrations are forward-only and additive within a
  major version; `relay migrate` and `relay sql` apply them. A 1.x worker reads
  rows written by any 1.x publisher, so publishers and workers can be upgraded
  in any order.
- **The envelope and wire formats** (SQS attributes, BullMQ job data, webhook
  body and headers). A consumer on 1.x accepts what any 1.x worker sends.

Not covered: anything under `src/` not exported, the shape of log and error
messages, and metric names marked experimental in the OpenTelemetry semantic
conventions they follow.

## Docs

- [Architecture](docs/ARCHITECTURE.md) - the data model, the claim query, failure handling, ordering
- [Adopting relay](docs/MIGRATING.md) - moving an existing service from dual writes or a home-grown outbox
- [Decision records](docs/adr)
- [Changelog](CHANGELOG.md)

## Development

```bash
bun install
bun run infra:up        # Postgres 16, Redis 7, LocalStack (SQS)
bun run generate        # Prisma clients for tests and the example
bun run check           # lint, typecheck, all tests
```

Integration suites skip with a warning when their infrastructure is not
running. Requires Bun 1.3+; the published packages run on Node 20+ as well.
