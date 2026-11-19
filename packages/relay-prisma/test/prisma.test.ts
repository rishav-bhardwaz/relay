import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { PrismaPg } from "@prisma/adapter-pg";
import { Consumer, defineEvent, Outbox } from "@rishav-bhardwaz/relay-core";
import { migrate, PostgresInbox, PostgresOutboxStore } from "@rishav-bhardwaz/relay-postgres";
import pg from "pg";
import { z } from "zod";
import { prismaClientOf, prismaSql, prismaTransaction } from "../src/index.ts";
import { PrismaClient } from "./generated/client.ts";

const url = process.env.RELAY_TEST_PG_URL!;
const available = await new pg.Client({ connectionString: url, connectionTimeoutMillis: 1_500 })
  .connect()
  .then(async (c) => {
    await c.end();
    return true;
  })
  .catch(() => false);

const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }), {
  key: (p) => p.orderId,
});

describe.skipIf(!available)("relay on Prisma 7", () => {
  const schema = `p_${randomBytes(4).toString("hex")}`;
  const prisma = new PrismaClient({ adapter: new PrismaPg({ connectionString: url }) });
  const store = new PostgresOutboxStore({ sql: prismaSql(prisma), schema });
  const inbox = new PostgresInbox({ schema });
  const outbox = new Outbox({ store });
  const transaction = prismaTransaction(prisma);

  beforeAll(async () => {
    await migrate(transaction, schema);
    await prisma.$executeRawUnsafe(
      `CREATE TABLE IF NOT EXISTS widgets (id text PRIMARY KEY, name text NOT NULL)`,
    );
  });
  afterAll(async () => {
    await prisma.$executeRawUnsafe(`DROP SCHEMA "${schema}" CASCADE`);
    await prisma.$disconnect();
  });

  test("publish commits and rolls back with the Prisma transaction", async () => {
    await prisma.$transaction(async (tx) => {
      await tx.widget.create({ data: { id: `w-${randomBytes(3).toString("hex")}`, name: "kept" } });
      await outbox.publish(prismaSql(tx), OrderPaid, { orderId: "o-1" }, { dedupeKey: "o-1" });
    });
    await prisma
      .$transaction(async (tx) => {
        await outbox.publish(prismaSql(tx), OrderPaid, { orderId: "o-2" });
        throw new Error("rollback");
      })
      .catch(() => {});
    const again = await prisma.$transaction((tx) =>
      outbox.publish(prismaSql(tx), OrderPaid, { orderId: "o-1" }, { dedupeKey: "o-1" }),
    );
    expect(again.deduplicated).toBe(true);
    expect((await store.stats()).pending).toBe(1);
  });

  test("claim, fail and complete run through $queryRawUnsafe", async () => {
    const [m] = await store.claim("w", 10, 30_000);
    expect(m!.envelope.payload).toEqual({ orderId: "o-1" });
    await store.fail("w", m!.envelope.id, "transient", 0);
    const [again] = await store.claim("w", 10, 30_000);
    expect(again!.attempt).toBe(2);
    await store.complete("w", [again!.envelope.id]);
    expect(await store.stats()).toMatchObject({ pending: 0, dead: 0 });
  });

  test("handlers write through the typed Prisma transaction client, once", async () => {
    const consumer = new Consumer({ name: "widgets", inbox, transaction }).on(
      OrderPaid,
      async (p, { tx }) => {
        await prismaClientOf<PrismaClient>(tx).widget.create({
          data: { id: p.orderId, name: "from event" },
        });
      },
    );
    const orderId = `o-${randomBytes(4).toString("hex")}`;
    const envelope = {
      id: crypto.randomUUID(),
      type: OrderPaid.type,
      key: orderId,
      payload: { orderId },
      headers: {},
      occurredAt: new Date().toISOString(),
    };
    expect(await consumer.handle(envelope)).toBe("processed");
    expect(await consumer.handle(envelope)).toBe("duplicate");
    expect(await prisma.widget.count({ where: { id: orderId } })).toBe(1);
  });

  test("prismaClientOf refuses a Sql it did not make", () => {
    expect(() => prismaClientOf({ query: async () => [] })).toThrow(TypeError);
  });
});
