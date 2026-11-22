# Example: NestJS + Prisma 7 + SQS FIFO

An order service that publishes `order.paid` in the same Prisma transaction
that marks the order paid, delivers it through SQS FIFO, and writes a receipt
exactly once on the consuming side.

```bash
bun run infra:up                       # from the repo root
cd examples/nest-prisma-orders
bun run generate                       # Prisma client
bun src/main.ts
# paid 5 orders; waiting for receipts...
# 5/5 receipts written - outbox -> SQS FIFO -> inbox, exactly once
```

| file                      | what it shows                                                                                           |
| ------------------------- | ------------------------------------------------------------------------------------------------------- |
| `src/orders.service.ts`   | `outbox.publish(prismaSql(tx), ...)` inside `prisma.$transaction`                                       |
| `src/receipts.service.ts` | `@OnRelayEvent` handler writing through the typed transaction client                                    |
| `src/app.module.ts`       | `RelayModule.forRootAsync`: Postgres store over Prisma, SQS transport, SQS consumer as a managed source |
