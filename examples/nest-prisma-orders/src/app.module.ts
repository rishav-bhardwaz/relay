import { SQSClient } from "@aws-sdk/client-sqs";
import { Global, Module } from "@nestjs/common";
import { RelayModule } from "@rishav-bhardwaz/relay-nestjs";
import { PostgresInbox, PostgresOutboxStore } from "@rishav-bhardwaz/relay-postgres";
import { prismaSql, prismaTransaction } from "@rishav-bhardwaz/relay-prisma";
import { SqsConsumer, SqsTransport } from "@rishav-bhardwaz/relay-sqs";
import { config } from "./config.ts";
import { OrdersService } from "./orders.service.ts";
import { PrismaService } from "./prisma.service.ts";
import { ReceiptsService } from "./receipts.service.ts";

export const QUEUE_URL = "QUEUE_URL";

export function sqsClient() {
  return new SQSClient({
    endpoint: config.sqsEndpoint,
    region: "ap-south-1",
    credentials: { accessKeyId: "test", secretAccessKey: "test" },
  });
}

@Global()
@Module({ providers: [PrismaService], exports: [PrismaService] })
class PrismaModule {}

/** Built per process with the queue URL the bootstrap resolved. */
export function appModule(queueUrl: string) {
  @Module({
    imports: [
      PrismaModule,
      RelayModule.forRootAsync({
        inject: [PrismaService],
        useFactory: (prisma: PrismaService) => {
          const client = sqsClient();
          return {
            store: new PostgresOutboxStore({ sql: prismaSql(prisma), schema: config.relaySchema }),
            transaction: prismaTransaction(prisma),
            worker: { transport: new SqsTransport({ client, queueUrl }), idleMs: 200 },
            consumer: {
              name: "receipts",
              inbox: new PostgresInbox({ schema: config.relaySchema }),
            },
            sources: (consumer) => [
              new SqsConsumer({ client, queueUrl, consumer, waitTimeSeconds: 1 }),
            ],
          };
        },
      }),
    ],
    providers: [OrdersService, ReceiptsService],
  })
  class AppModule {}
  return AppModule;
}
