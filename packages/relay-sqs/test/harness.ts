import { randomBytes } from "node:crypto";
import {
  CreateQueueCommand,
  DeleteQueueCommand,
  ListQueuesCommand,
  ReceiveMessageCommand,
  SQSClient,
} from "@aws-sdk/client-sqs";
import { defineEvent, type Envelope, uuidv7 } from "@rishav-bhardwaz/relay-core";
import { z } from "zod";

export const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }), {
  key: (p) => p.orderId,
});

export const client = new SQSClient({
  endpoint: process.env.RELAY_TEST_SQS_ENDPOINT,
  region: "us-east-1",
  credentials: { accessKeyId: "test", secretAccessKey: "test" },
});

export async function sqsAvailable(): Promise<boolean> {
  try {
    await client.send(new ListQueuesCommand({}), { abortSignal: AbortSignal.timeout(2_000) });
    return true;
  } catch {
    console.warn(
      `[relay] SQS not reachable at ${process.env.RELAY_TEST_SQS_ENDPOINT} - run \`bun run infra:up\``,
    );
    return false;
  }
}

const created: string[] = [];

export async function queue(fifo = false): Promise<string> {
  const name = `relay-${randomBytes(4).toString("hex")}${fifo ? ".fifo" : ""}`;
  const { QueueUrl } = await client.send(
    new CreateQueueCommand({
      QueueName: name,
      Attributes: fifo ? { FifoQueue: "true" } : {},
    }),
  );
  created.push(QueueUrl!);
  return QueueUrl!;
}

export async function dropQueues(): Promise<void> {
  await Promise.all(
    created.splice(0).map((QueueUrl) => client.send(new DeleteQueueCommand({ QueueUrl }))),
  );
}

export async function drain(queueUrl: string, expected: number, timeoutMs = 10_000) {
  const bodies: { body: string; attributes: Record<string, string>; type?: string }[] = [];
  const deadline = Date.now() + timeoutMs;
  while (bodies.length < expected && Date.now() < deadline) {
    const { Messages = [] } = await client.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: 10,
        WaitTimeSeconds: 1,
        MessageSystemAttributeNames: ["All"],
        MessageAttributeNames: ["All"],
      }),
    );
    for (const m of Messages) {
      bodies.push({
        body: m.Body!,
        attributes: (m.Attributes ?? {}) as Record<string, string>,
        type: m.MessageAttributes?.["relay-type"]?.StringValue,
      });
    }
  }
  return bodies;
}

export function envelope(orderId: string, key: string | null = orderId): Envelope {
  return {
    id: uuidv7(),
    type: OrderPaid.type,
    key,
    payload: { orderId },
    headers: {},
    occurredAt: new Date().toISOString(),
  };
}
