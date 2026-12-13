# Changelog

## 1.1.0 - 2026-12-13

- `@riszzav/relay`: the whole library in one install. Core at the root;
  `postgres`, `prisma`, `nestjs`, `sqs`, `bullmq`, `webhook`, `otel` and
  `testing` as subpaths; the `relay` CLI included. Each part is still
  published on its own.
- Framework peers (`@prisma/client`, `@nestjs/*`, `@aws-sdk/client-sqs`,
  `bullmq`, `@opentelemetry/api`) are optional, so npm installs them only if
  the app depends on them.
- Packages are published to npm under `@riszzav`.

## 1.0.0 - 2026-12-13

First stable release. The public API, the database schema and the wire
formats are now covered by semantic versioning (see the README's Stability
section); `test/api.test.ts` pins every entry point.

- Packages now build in dependency order (TypeScript project references); the
  `build` step had depended on alphabetical order since 0.3.
- CI runs the compiled packages on Node 20, 22 and 24.

## 0.9.0

- Chaos suite on Postgres: four workers, three consumers, failing sends, lease
  stalls, lost acks, crashing handlers, concurrent duplicates, a killed worker
  and rolled-back transactions - exactly-once effects and per-key order hold.
- Property tests (fast-check) for ids, envelopes, retry bounds and the worker's
  delivery, dead-letter and ordering contract.
- End-to-end test: Postgres outbox → SQS FIFO and webhook → Postgres inboxes.
- Docs: README, architecture, adoption guide, decision records.

## 0.8.0

- `@riszzav/relay-otel`: `otelHeaders` (W3C trace context into every
  envelope), `otelMiddleware` (a CONSUMER span per message, parented to the
  publisher's trace), `otelObserver` (published / delivered / retried / dead /
  consumed counters, delivery-age and handler-duration histograms) and
  `observeOutbox` (lag, pending, in-flight and dead gauges).

## 0.7.0

- `@riszzav/relay-cli`: `relay migrate`, `relay sql` (migration SQL for
  Prisma Migrate and other tools), `relay stats` (exits 1 while dead letters
  exist, for cron alerts), `relay dead list`, `relay dead replay` (`--type`,
  `--id`, `--limit`, `--dry-run`) and `relay purge --delivered 7d --inbox 14d`.

## 0.6.0

- `@riszzav/relay-prisma`: `prismaSql`, `prismaTransaction` and
  `prismaClientOf` (handlers write through the typed transaction client).
  Structural types: Prisma 6 and 7, any generated output path.
- `relay-postgres`: the migration lock no longer returns a `void` column, which
  Prisma's raw query API cannot read.
- `examples/nest-prisma-orders`: NestJS + Prisma 7 + SQS FIFO, run end to end
  in CI.

## 0.5.0

- `@riszzav/relay-webhook`: Standard Webhooks signing and verification
  (secret rotation, replay window, timing-safe compare), `WebhookTransport`
  (2xx delivered; 5xx, timeouts, 408/409/425/429 retried; other 4xx and
  redirects permanent), per-origin circuit breakers, and `receiveWebhook` for
  exactly-once processing on the receiving side.

## 0.4.0

- `@riszzav/relay-nestjs`: global `RelayModule` (`forRoot`,
  `forRootAsync`) providing `Outbox`, an optional managed `RelayWorker` and
  `Consumer`, `@OnRelayEvent` handler discovery, inbound sources started after
  handlers and stopped before the worker, and `RelayHealth`. Works with NestJS
  10, 11 and 12.

## 0.3.0

- `@riszzav/relay-bullmq`: `BullMqTransport` (envelope id as job id,
  jittered exponential back-off by default) and `createBullMqConsumer` /
  `relayProcessor` (permanent failures become `UnrecoverableError`). Delivery
  through BullMQ is unordered; use SQS FIFO for per-key order.

## 0.2.0

- `@riszzav/relay-sqs`: `SqsTransport` (batches of ten; on FIFO queues the
  ordering key is the message group and the envelope id the deduplication id),
  `SqsConsumer` (long polling, visibility heartbeat, exponential back-off,
  dead-letter queue, FIFO group ordering) and `sqsLambdaHandler` (partial batch
  failures; a failure fails the rest of its FIFO group).
- `RelayWorker` store contract: `fail()` takes a retry delay, applied on the
  store's clock.

## 0.1.0

- `@riszzav/relay-core`: `defineEvent` and `EventRegistry` (zod payloads,
  versioned types, ordering keys), the wire envelope, UUIDv7 ids, `Outbox`,
  `RelayWorker` with full-jitter retries and dead letters, `Router`, `Consumer`
  with inbox dedupe, and in-memory implementations under `/testing`.
- `@riszzav/relay-postgres`: migrations, `PostgresOutboxStore`
  (`SKIP LOCKED` claims, leases, fenced settles, per-key ordering),
  `PostgresInbox`, `PgNotifyWaker`, and `pg` adapters.
