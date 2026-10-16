# Changelog

## 0.1.0

- `@rishav-bhardwaz/relay-core`: `defineEvent` and `EventRegistry` (zod payloads,
  versioned types, ordering keys), the wire envelope, UUIDv7 ids, `Outbox`,
  `RelayWorker` with full-jitter retries and dead letters, `Router`, `Consumer`
  with inbox dedupe, and in-memory implementations under `/testing`.
- `@rishav-bhardwaz/relay-postgres`: migrations, `PostgresOutboxStore`
  (`SKIP LOCKED` claims, leases, fenced settles, per-key ordering),
  `PostgresInbox`, `PgNotifyWaker`, and `pg` adapters.
