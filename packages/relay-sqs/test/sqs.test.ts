import { afterAll, describe, expect, test } from "bun:test";
import { SendMessageCommand } from "@aws-sdk/client-sqs";
import { Consumer, decodeEnvelope, encodeEnvelope } from "@rishav-bhardwaz/relay-core";
import { MemoryInbox, memoryTransaction } from "@rishav-bhardwaz/relay-core/testing";
import { SqsConsumer } from "../src/consumer.ts";
import { SqsTransport } from "../src/transport.ts";
import { client, drain, dropQueues, envelope, OrderPaid, queue, sqsAvailable } from "./harness.ts";

const available = await sqsAvailable();

describe.skipIf(!available)("SqsTransport", () => {
  afterAll(dropQueues);

  test("sends any number of envelopes, ten per request, intact", async () => {
    const url = await queue();
    const envelopes = Array.from({ length: 25 }, (_, i) => envelope(`o-${i}`));
    const results = await new SqsTransport({ client, queueUrl: url }).send(envelopes);
    expect(results.every((r) => r.ok)).toBe(true);
    const received = await drain(url, 25);
    expect(received).toHaveLength(25);
    const ids = new Set(received.map((m) => decodeEnvelope(m.body).id));
    expect(ids).toEqual(new Set(envelopes.map((e) => e.id)));
    expect(received[0]!.type).toBe("order.paid@v1");
  });

  test("FIFO: key is the group, id deduplicates a resend", async () => {
    const url = await queue(true);
    const transport = new SqsTransport({ client, queueUrl: url });
    const a = envelope("o-1");
    const unkeyed = envelope("o-2", null);
    await transport.send([a, unkeyed]);
    await transport.send([a]); // the worker resent after losing its lease
    const received = await drain(url, 3, 4_000);
    expect(received).toHaveLength(2);
    const groups = Object.fromEntries(
      received.map((m) => [decodeEnvelope(m.body).id, m.attributes.MessageGroupId]),
    );
    expect(groups[a.id]).toBe("o-1");
    expect(groups[unkeyed.id]).toBe(unkeyed.id);
  });

  test("routes per message", async () => {
    const [orders, rest] = [await queue(), await queue()];
    const transport = new SqsTransport({
      client,
      queueUrl: (e) => (e.key === "o-1" ? orders : rest),
    });
    await transport.send([envelope("o-1"), envelope("o-2")]);
    expect(await drain(orders, 1)).toHaveLength(1);
    expect(await drain(rest, 1)).toHaveLength(1);
  });

  test("a message SQS rejects comes back as a permanent failure", async () => {
    const url = await queue();
    const huge = { ...envelope("o-1"), payload: { orderId: "x".repeat(1_100_000) } };
    const [result] = await new SqsTransport({ client, queueUrl: url }).send([huge]);
    expect(result).toMatchObject({ ok: false });
  });

  test("an unreachable endpoint fails the batch retryably", async () => {
    const { SQSClient } = await import("@aws-sdk/client-sqs");
    const dead = new SQSClient({
      endpoint: "http://127.0.0.1:9",
      region: "us-east-1",
      credentials: { accessKeyId: "x", secretAccessKey: "x" },
      maxAttempts: 1,
    });
    const [result] = await new SqsTransport({
      client: dead,
      queueUrl: "http://127.0.0.1:9/q",
    }).send([envelope("o-1")]);
    expect(result).toMatchObject({ ok: false });
    expect((result as { permanent?: boolean }).permanent).toBeUndefined();
  });
});

describe.skipIf(!available)("SqsConsumer", () => {
  afterAll(dropQueues);

  function consumer(behaviour: (orderId: string) => void = () => {}) {
    const handled: string[] = [];
    const relayConsumer = new Consumer({
      name: "test",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
    }).on(OrderPaid, (p) => {
      behaviour(p.orderId);
      handled.push(p.orderId);
    });
    return { relayConsumer, handled };
  }

  test("processes and deletes; a duplicate is deleted without running twice", async () => {
    const url = await queue();
    const e = envelope("o-1");
    await new SqsTransport({ client, queueUrl: url }).send([e]);
    await client.send(new SendMessageCommand({ QueueUrl: url, MessageBody: encodeEnvelope(e) }));
    const { relayConsumer, handled } = consumer();
    const sqs = new SqsConsumer({
      client,
      queueUrl: url,
      consumer: relayConsumer,
      waitTimeSeconds: 1,
    });
    while ((await sqs.poll()) > 0);
    expect(handled).toEqual(["o-1"]);
    expect(await drain(url, 1, 1_500)).toHaveLength(0);
  });

  test("a failure is backed off and retried", async () => {
    const url = await queue();
    await new SqsTransport({ client, queueUrl: url }).send([envelope("o-1")]);
    let attempts = 0;
    const { relayConsumer, handled } = consumer(() => {
      attempts += 1;
      if (attempts === 1) throw new Error("downstream timeout");
    });
    const errors: unknown[] = [];
    const sqs = new SqsConsumer({
      client,
      queueUrl: url,
      consumer: relayConsumer,
      waitTimeSeconds: 1,
      retryBaseSeconds: 1,
      onError: (e) => errors.push(e),
    });
    await sqs.poll();
    expect(errors).toHaveLength(1);
    await Bun.sleep(1_200);
    await sqs.poll();
    expect(handled).toEqual(["o-1"]);
  });

  test("poison goes to the dead-letter queue and the queue keeps moving", async () => {
    const [url, dlq] = [await queue(), await queue()];
    await client.send(
      new SendMessageCommand({ QueueUrl: url, MessageBody: "definitely not an envelope" }),
    );
    await new SqsTransport({ client, queueUrl: url }).send([envelope("o-2")]);
    const { relayConsumer, handled } = consumer();
    const sqs = new SqsConsumer({
      client,
      queueUrl: url,
      consumer: relayConsumer,
      waitTimeSeconds: 1,
      deadLetterQueueUrl: dlq,
    });
    while ((await sqs.poll()) > 0);
    expect(handled).toEqual(["o-2"]);
    const dead = await drain(dlq, 1);
    expect(dead[0]!.body).toBe("definitely not an envelope");
  });

  test("FIFO: a failed message holds back the rest of its group", async () => {
    const url = await queue(true);
    const transport = new SqsTransport({ client, queueUrl: url });
    await transport.send([envelope("a", "A"), { ...envelope("a2", "A") }, envelope("b", "B")]);
    let failA = true;
    const { relayConsumer, handled } = consumer((id) => {
      if (id === "a" && failA) throw new Error("not yet");
    });
    const sqs = new SqsConsumer({
      client,
      queueUrl: url,
      consumer: relayConsumer,
      waitTimeSeconds: 1,
      retryBaseSeconds: 1,
    });
    await sqs.poll();
    expect(handled).not.toContain("a2");
    failA = false;
    const deadline = Date.now() + 8_000;
    while (handled.length < 3 && Date.now() < deadline) await sqs.poll();
    expect(handled.filter((h) => h !== "b")).toEqual(["a", "a2"]);
  });

  test("start/stop runs the loop", async () => {
    const url = await queue();
    await new SqsTransport({ client, queueUrl: url }).send([envelope("o-9")]);
    const { relayConsumer, handled } = consumer();
    const sqs = new SqsConsumer({
      client,
      queueUrl: url,
      consumer: relayConsumer,
      waitTimeSeconds: 1,
    });
    sqs.start();
    const deadline = Date.now() + 5_000;
    while (handled.length === 0 && Date.now() < deadline) await Bun.sleep(50);
    await sqs.stop();
    expect(handled).toEqual(["o-9"]);
    expect(sqs.running).toBe(false);
  });
});
