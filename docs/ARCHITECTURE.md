# Architecture

```
 request ──► BEGIN
             UPDATE orders ...                      application writes
             INSERT INTO relay.outbox ...           outbox.publish(tx, ...)
             COMMIT ──► NOTIFY relay_outbox         statement-level trigger
                              │
                              ▼
               RelayWorker (any number, any process)
                 claim ─ SKIP LOCKED + lease + per-key head
                 send  ─ Router ─► SqsTransport | BullMqTransport | WebhookTransport | yours
                 settle ─ delivered / retry at now()+backoff / dead   (fenced by locked_by)
                              │
                              ▼  at least once
               Consumer.handle(envelope)
                 BEGIN
                 INSERT INTO relay.inbox (consumer, message_id) ON CONFLICT DO NOTHING
                   └─ conflict? ─► "duplicate", COMMIT, done
                 handler(payload, { tx })            handler writes, same transaction
                 COMMIT                              effect + inbox row, or neither
```

## Events

`defineEvent(name, version, schema, { key })` gives a type `order.paid@v1`.
Publishing validates the payload before anything is written, so a bad payload
fails the request instead of poisoning the queue. A breaking change is a new
version (`@v2`), published alongside the old until every consumer handles it;
the router can send versions to different transports.

The **key** is what ordering is defined over - usually the aggregate id.

## The outbox table

| column                      | purpose                                                                                             |
| --------------------------- | --------------------------------------------------------------------------------------------------- |
| `id uuid`                   | UUIDv7: time-ordered, so `ORDER BY id` is publish order and the primary key index stays append-only |
| `status`                    | `pending` → `delivered` or `dead`                                                                   |
| `attempts`, `available_at`  | retry schedule; `available_at` is set from the database clock                                       |
| `locked_by`, `locked_until` | the lease                                                                                           |
| `dedupe_key`                | optional unique key: publishing the same business fact twice is a no-op                             |

Partial indexes keep each query on a small index: due pending rows, the head
of each key, dead rows, and delivered rows for purging.

## Claiming

```sql
WITH candidates AS (
  SELECT id FROM outbox o
   WHERE status = 'pending' AND available_at <= now()
     AND (locked_until IS NULL OR locked_until < now())
     AND (key IS NULL OR NOT EXISTS (
           SELECT 1 FROM outbox p WHERE p.status = 'pending' AND p.key = o.key AND p.id < o.id))
   ORDER BY available_at, id LIMIT $2
   FOR UPDATE SKIP LOCKED)
UPDATE outbox SET locked_by = $1, locked_until = now() + lease, attempts = attempts + 1 ...
```

- `SKIP LOCKED` lets many workers claim concurrently without blocking each other.
- The **lease** (`locked_until`) recovers from a worker that dies holding rows:
  once it lapses, another worker claims them. No heartbeats, no coordinator.
- **Fencing**: `complete` and `fail` only update rows whose `locked_by` is the
  caller. A worker that stalled past its lease cannot overwrite the result of
  the worker that took over.
- **Head-of-line per key**: a row is claimable only if no earlier pending row
  shares its key. A failing event holds back later events of the same key -
  that is what ordering means - and nothing else. When an event becomes a dead
  letter it stops blocking its key; replaying it later delivers it after its
  successors, which is the trade-off for not wedging a key forever.

## Waking up

An `AFTER INSERT ... FOR EACH STATEMENT` trigger calls `pg_notify`. The worker
LISTENs on a dedicated connection and wakes immediately; the poll interval is
only a fallback, so delivery latency is milliseconds without hot polling.
A statement-level trigger sends one notification per insert batch, not per row.

## Failure handling

| what fails                                      | what happens                                                  |
| ----------------------------------------------- | ------------------------------------------------------------- |
| transaction rolls back                          | the outbox row rolls back with it; nothing is sent            |
| process dies after commit                       | the row is pending; any worker delivers it                    |
| transport returns retryable error               | `available_at = now() + full-jitter backoff`, attempts kept   |
| transport rejects permanently (4xx, validation) | dead letter at once                                           |
| attempts exhausted                              | dead letter; `relay dead replay` returns it to pending        |
| worker dies mid-send                            | lease lapses, another worker re-sends: **a duplicate**        |
| send succeeds, ack lost                         | retried: **a duplicate**                                      |
| broker redelivers                               | **a duplicate**                                               |
| handler throws                                  | handler writes and inbox row roll back; the broker redelivers |

Every duplicate in that table is absorbed by the inbox. Nothing in relay tries
to prevent duplicates on the wire - that is not achievable across a network -
it makes them harmless at the effect.

## Ordering, precisely

relay orders by id, and ids come from the publishing process's clock. Two
transactions in different processes that publish events with the **same key at
the same time** can commit in a different order from their ids. Serialise
writes to one aggregate - the row lock from `UPDATE orders ... WHERE id = $1`
does this already - and per-key order is exact. The chaos test publishes this way.

## Transports

| transport    | delivery id                           | ordering                     | notes                                           |
| ------------ | ------------------------------------- | ---------------------------- | ----------------------------------------------- |
| SQS FIFO     | `MessageDeduplicationId` = message id | `MessageGroupId` = key       | 5-minute broker dedupe on top of the inbox      |
| SQS standard | message id in attributes              | none                         |                                                 |
| BullMQ       | `jobId` = message id                  | none (groups are BullMQ Pro) | duplicate adds are ignored while the job exists |
| Webhook      | `webhook-id` = message id             | per key, via relay           | receivers dedupe on `webhook-id`                |

## Consumers

`Consumer` is transport-agnostic: `SqsConsumer`, the Lambda handler, the
BullMQ processor and `receiveWebhook` all end in `consumer.handle(envelope)`.
Handlers get `{ tx, envelope }`; writing through `tx` is what makes the effect
exactly-once. A handler that calls an external API should pass the message id
as that API's idempotency key - the inbox protects your database, not theirs.

## Observability

`relay-otel` puts W3C trace context in envelope headers at publish time and
continues it in the consumer, so one trace spans request → commit → worker →
broker → handler. Metrics use bounded attributes only (event type, consumer,
outcome). The gauge to alert on is `relay.outbox.lag`.
