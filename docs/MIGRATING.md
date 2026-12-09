# Adopting relay in an existing service

Most services that need relay already have one of three things:

1. **Dual writes** - save, then send to the queue in the next line.
2. **Fire-and-forget after commit** - an event emitter or `afterCommit` hook.
3. **A home-grown outbox** - an `events` table and a cron that polls it.

All three move to relay the same way, one event type at a time, without a
flag day.

## 1. Install and migrate

```bash
bunx relay sql --schema relay > prisma/migrations/<timestamp>_relay/migration.sql
```

Using the generated SQL as a normal migration keeps your migration tool the
single owner of the schema. (`relay migrate` does the same directly and takes
an advisory lock, so it is safe from several pods at once.)

## 2. Define the events you already send

Write one `defineEvent` per message type, with a zod schema matching today's
payload exactly - consumers must not notice the switch. Pick the key: the id
whose events must stay in order (order, user, account). Put the definitions in
a package both producer and consumers import.

## 3. Start consuming idempotently - before changing producers

Wrap the existing consumer's handler in a relay `Consumer` with a
`PostgresInbox`. With `unknownEvents: "ignore"` it accepts today's messages
unchanged. Duplicates from the old path are now harmless, which makes the
cut-over safe to retry and roll back.

If the old messages have no stable id, derive one in an adapter (for example
from the old outbox row id) before calling `consumer.handle` - the inbox needs
the same id on every delivery of the same event.

## 4. Move producers to the outbox, one event at a time

```diff
- await this.prisma.order.update({ ... });
- await this.queue.send({ type: "order.paid", orderId });
+ await this.prisma.$transaction(async (tx) => {
+   await tx.order.update({ ... });
+   await this.outbox.publish(prismaSql(tx), OrderPaid, { orderId, amountPaise });
+ });
```

Deploy with the relay worker running. For a home-grown outbox, stop inserting
into the old table for that event and let the old poller drain it; both can run
side by side because the consumer now dedupes.

## 5. Remove the old path

Once the old table is empty and the old poller has nothing to do, delete them.
Add `relay purge` to a daily job, alert on `relay.outbox.lag`, and add
`relay stats` (non-zero exit on dead letters) to whatever checks your crons.

## Checklist per event type

- [ ] `defineEvent` with the current payload shape and a key
- [ ] consumer wrapped with an inbox, deployed
- [ ] producer publishes inside the transaction
- [ ] old send removed, old outbox rows drained
- [ ] dashboards: lag, dead letters, duplicates skipped
