# 1. A polling outbox on Postgres, not change data capture

Date: 2026-10-05 · Status: accepted

## Context

The outbox has to be read by something. Debezium-style CDC reads the WAL and
has the lowest latency, but needs Kafka Connect or similar, replication slots
(which hold WAL and fill disks when the reader stops) and operational skills
most teams running a NestJS service on RDS do not have.

## Decision

Workers claim rows with `FOR UPDATE SKIP LOCKED` and leases, woken by
`LISTEN/NOTIFY`, with polling as the fallback.

## Consequences

- Runs anywhere Postgres runs, including RDS and Neon, with no extra services.
- Latency is milliseconds while the NOTIFY connection is up, the poll interval
  otherwise.
- Throughput is bounded by the database: thousands of messages a second on a
  modest instance, which covers the services this is for. A system needing far
  more should use CDC.
