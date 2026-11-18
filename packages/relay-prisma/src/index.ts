import type { Sql, Transactor } from "@rishav-bhardwaz/relay-core";

/**
 * The slice of a Prisma client relay uses. Structural, so it matches Prisma 6
 * and 7, generated clients in any output path, and `$extends`-ed clients.
 */
export interface PrismaRawClient {
  $queryRawUnsafe<T = unknown>(query: string, ...values: unknown[]): Promise<T>;
}

export interface PrismaTransactionalClient<Tx extends PrismaRawClient = PrismaRawClient>
  extends PrismaRawClient {
  $transaction<R>(
    work: (tx: Tx) => Promise<R>,
    options?: { maxWait?: number; timeout?: number; isolationLevel?: string },
  ): Promise<R>;
}

const CLIENT = Symbol("relay:prisma-client");

interface PrismaSql extends Sql {
  readonly [CLIENT]: PrismaRawClient;
}

/**
 * relay's Sql over a Prisma client or interactive-transaction client:
 *
 *   await prisma.$transaction(async (tx) => {
 *     await tx.order.update({ where: { id }, data: { status: "PAID" } });
 *     await outbox.publish(prismaSql(tx), OrderPaid, { orderId: id });
 *   });
 */
export function prismaSql(client: PrismaRawClient): Sql {
  const sql: PrismaSql = {
    [CLIENT]: client,
    async query<T>(text: string, params: readonly unknown[] = []) {
      return (await client.$queryRawUnsafe<T[]>(text, ...params)) ?? [];
    },
  };
  return sql;
}

/**
 * The Prisma client behind a relay Sql - in a handler, the typed transaction
 * client, so handler writes use your models and commit with the inbox row:
 *
 *   @OnRelayEvent(OrderPaid)
 *   async send(payload, { tx }: HandlerContext) {
 *     await prismaClientOf<Prisma.TransactionClient>(tx).receipt.create({ data: { orderId: payload.orderId } });
 *   }
 */
export function prismaClientOf<T extends PrismaRawClient = PrismaRawClient>(sql: Sql): T {
  const client = (sql as Partial<PrismaSql>)[CLIENT];
  if (!client) throw new TypeError("this Sql was not created by prismaSql()");
  return client as T;
}

export interface PrismaTransactionOptions {
  maxWait?: number;
  timeout?: number;
  isolationLevel?: string;
}

/** A Transactor backed by Prisma interactive transactions. */
export function prismaTransaction<Tx extends PrismaRawClient>(
  prisma: PrismaTransactionalClient<Tx>,
  options?: PrismaTransactionOptions,
): Transactor {
  return (work) => prisma.$transaction((tx) => work(prismaSql(tx)), options);
}
