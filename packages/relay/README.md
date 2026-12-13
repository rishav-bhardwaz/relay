# @riszzav/relay

The whole of [relay](https://github.com/rishav-bhardwaz/relay) in one install.
Integrations are subpaths; install the library behind a subpath only if you use it.

```bash
bun add @riszzav/relay zod
```

| import                    | needs                                                |
| ------------------------- | ---------------------------------------------------- |
| `@riszzav/relay`          | - (outbox, worker, router, events)                   |
| `@riszzav/relay/postgres` | `pg` (or use the Prisma adapter)                     |
| `@riszzav/relay/prisma`   | `@prisma/client`                                     |
| `@riszzav/relay/nestjs`   | `@nestjs/common`, `@nestjs/core`, `reflect-metadata` |
| `@riszzav/relay/sqs`      | `@aws-sdk/client-sqs`                                |
| `@riszzav/relay/bullmq`   | `bullmq`                                             |
| `@riszzav/relay/webhook`  | -                                                    |
| `@riszzav/relay/otel`     | `@opentelemetry/api`                                 |
| `@riszzav/relay/testing`  | - (in-memory store for tests)                        |

```ts
import { defineEvent, Outbox } from "@riszzav/relay";
import { RelayModule } from "@riszzav/relay/nestjs";
import { prismaSql } from "@riszzav/relay/prisma";
```

The `relay` CLI (`bunx relay stats`) is included. Each part is also published
on its own (`@riszzav/relay-core`, `@riszzav/relay-nestjs`, ...).
