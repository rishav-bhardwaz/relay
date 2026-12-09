# 3. Ordering per key, with head-of-line blocking

Date: 2026-10-14 · Status: accepted

## Context

Global order would serialise everything. No order at all breaks consumers that
apply state changes (`paid` must not arrive after `refunded`).

## Decision

Events carry an optional key. The claim query takes a row only if no earlier
pending row has its key, so a key has at most one event in flight. SQS FIFO
uses the key as the message group, carrying the order through the broker.

## Consequences

- A failing event delays later events of the same key, and only those.
- A dead letter releases its key. Replaying it delivers it after its
  successors - chosen over wedging a key until a human intervenes.
- Ids come from the publisher's clock; same-key publishes must be serialised by
  the application (they usually are, by the aggregate's row lock).
