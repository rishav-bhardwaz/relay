# relay

Transactional outbox and idempotent inbox for TypeScript services on Postgres.

Publish a message in the same transaction as the data change it describes;
relay delivers it to your transport at least once, and consumers apply it
exactly once.

> Early development. See [CHANGELOG](CHANGELOG.md).

```bash
bun install
bun run infra:up   # Postgres, Redis, LocalStack
bun test
```
