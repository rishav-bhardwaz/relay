import { CreateQueueCommand } from "@aws-sdk/client-sqs";
import { migrate } from "@rishav-bhardwaz/relay-postgres";
import { prismaTransaction } from "@rishav-bhardwaz/relay-prisma";
import { sqsClient } from "./app.module.ts";
import { config } from "./config.ts";
import type { PrismaService } from "./prisma.service.ts";

/** What a real app does with migrations and IaC, done inline for a self-contained demo. */
export async function setup(prisma: PrismaService, queueName = config.queueName): Promise<string> {
  await prisma.$executeRawUnsafe(`CREATE TABLE IF NOT EXISTS orders (
    id text PRIMARY KEY, status text NOT NULL DEFAULT 'PENDING',
    amount_paise integer NOT NULL, created_at timestamptz NOT NULL DEFAULT now())`);
  await prisma.$executeRawUnsafe(`CREATE TABLE IF NOT EXISTS receipts (
    order_id text PRIMARY KEY, sent_at timestamptz NOT NULL DEFAULT now())`);
  await migrate(prismaTransaction(prisma), config.relaySchema);
  const { QueueUrl } = await sqsClient().send(
    new CreateQueueCommand({
      QueueName: queueName,
      Attributes: { FifoQueue: "true" },
    }),
  );
  return QueueUrl!;
}
