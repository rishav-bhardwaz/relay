# 2. Exactly-once effects come from the consumer's inbox

Date: 2026-10-09 · Status: accepted

## Context

No transport delivers exactly once across failures. Lost acks, lease expiry and
broker redelivery all create duplicates, and trying to prevent each one adds
coordination that still cannot cover all of them.

## Decision

relay promises at-least-once delivery and makes duplicates harmless where the
effect happens: the consumer inserts `(consumer, message_id)` into an inbox
table in the same transaction as the handler's writes.

## Consequences

- Correct under every failure in the architecture table, including ones we
  did not anticipate - the chaos test checks this.
- Each consumer needs its database for the inbox; handlers must write through
  the provided transaction. Effects outside the database (emails, payments)
  need the message id as the external idempotency key.
- The inbox grows with traffic; `relay purge --inbox` trims it past the
  broker's maximum redelivery window.
