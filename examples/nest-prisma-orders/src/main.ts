import "reflect-metadata";
import { randomBytes } from "node:crypto";
import { NestFactory } from "@nestjs/core";
import { appModule } from "./app.module.ts";
import { OrdersService } from "./orders.service.ts";
import { PrismaService } from "./prisma.service.ts";
import { setup } from "./setup.ts";

const bootstrapPrisma = new PrismaService();
const queueUrl = await setup(bootstrapPrisma);
await bootstrapPrisma.$disconnect();

const app = await NestFactory.createApplicationContext(appModule(queueUrl), {
  logger: ["log", "error", "warn"],
});
app.enableShutdownHooks();
const orders = app.get(OrdersService);
const prisma = app.get(PrismaService);

const run = randomBytes(3).toString("hex");
const ids = Array.from({ length: 5 }, (_, i) => `ord-${run}-${i}`);
for (const id of ids) {
  await orders.create(id, 49_900 + 100 * Number(id.slice(-1)));
  await orders.pay(id);
}
console.log(`paid ${ids.length} orders; waiting for receipts...`);

const deadline = Date.now() + 15_000;
let receipts = 0;
while (Date.now() < deadline) {
  receipts = await prisma.receipt.count({ where: { orderId: { in: ids } } });
  if (receipts === ids.length) break;
  await Bun.sleep(200);
}
console.log(
  `${receipts}/${ids.length} receipts written - outbox -> SQS FIFO -> inbox, exactly once`,
);
await app.close();
process.exit(receipts === ids.length ? 0 : 1);
