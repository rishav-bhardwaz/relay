# 5. Structural types for drivers; no hard dependency on pg or Prisma

Date: 2026-11-18 · Status: accepted

## Decision

`relay-postgres` talks to a two-method `Sql` interface. `pgSql` adapts a
node-postgres pool or client; `prismaSql` adapts any Prisma client or
interactive transaction through `$queryRawUnsafe`. Both describe the driver
structurally instead of importing its types.

## Consequences

- One store implementation for pg, Prisma 6, Prisma 7 (with driver adapters),
  `$extends`-ed clients and generated clients in any output path.
- relay does not pin a driver version; services upgrade Prisma on their own schedule.
- The SQL must stay inside what every adapter can return (Prisma cannot read a
  `void` column, so `pg_advisory_xact_lock` is wrapped in a `SELECT 1`).
