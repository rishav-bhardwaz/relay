# 4. UUIDv7 message ids, generated in process

Date: 2026-10-02 · Status: accepted

## Decision

Message ids are UUIDv7, monotonic within a process (a counter covers ids made
in the same millisecond and a clock that steps backwards).

## Consequences

- The id is the delivery id everywhere: SQS dedupe id, BullMQ job id,
  `webhook-id`, inbox key. One value to grep for across systems.
- Ids sort by time, so the primary key index is append-only and `ORDER BY id`
  is publish order without another column.
- The timestamp in the id gives delivery age without an extra lookup.
