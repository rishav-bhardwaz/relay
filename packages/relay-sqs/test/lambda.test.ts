import { describe, expect, test } from "bun:test";
import { Consumer, encodeEnvelope } from "@rishav-bhardwaz/relay-core";
import { MemoryInbox, memoryTransaction } from "@rishav-bhardwaz/relay-core/testing";
import { inGroups } from "../src/groups.ts";
import { type SqsRecord, sqsLambdaHandler } from "../src/lambda.ts";
import { envelope, OrderPaid } from "./harness.ts";

function record(orderId: string, group?: string, body?: string): SqsRecord {
  return {
    messageId: `m-${orderId}`,
    body: body ?? encodeEnvelope(envelope(orderId)),
    attributes: group ? { MessageGroupId: group } : {},
  };
}

function consumer(failOn: string[] = []) {
  const handled: string[] = [];
  const c = new Consumer({
    name: "test",
    inbox: new MemoryInbox(),
    transaction: memoryTransaction,
  }).on(OrderPaid, (p) => {
    if (failOn.includes(p.orderId)) throw new Error(`cannot ${p.orderId}`);
    handled.push(p.orderId);
  });
  return { c, handled };
}

describe("sqsLambdaHandler", () => {
  test("reports only the records that failed", async () => {
    const { c, handled } = consumer(["b"]);
    const result = await sqsLambdaHandler(c)({ Records: [record("a"), record("b"), record("c")] });
    expect(result.batchItemFailures).toEqual([{ itemIdentifier: "m-b" }]);
    expect(handled.sort()).toEqual(["a", "c"]);
  });

  test("FIFO: a failure fails the rest of its group, other groups carry on", async () => {
    const { c, handled } = consumer(["a2"]);
    const result = await sqsLambdaHandler(c)({
      Records: [record("a1", "A"), record("a2", "A"), record("a3", "A"), record("b1", "B")],
    });
    expect(result.batchItemFailures.map((f) => f.itemIdentifier).sort()).toEqual(["m-a2", "m-a3"]);
    expect(handled.sort()).toEqual(["a1", "b1"]);
  });

  test("a redelivered record is acknowledged without running the handler again", async () => {
    const { c, handled } = consumer();
    const r = record("a");
    await sqsLambdaHandler(c)({ Records: [r] });
    const again = await sqsLambdaHandler(c)({ Records: [r] });
    expect(again.batchItemFailures).toEqual([]);
    expect(handled).toEqual(["a"]);
  });

  test("a poison record goes to the permanent-failure hook when there is one", async () => {
    const { c } = consumer();
    const poisoned: string[] = [];
    const bad = record("x", undefined, "{not json");
    expect((await sqsLambdaHandler(c)({ Records: [bad] })).batchItemFailures).toHaveLength(1);
    const handler = sqsLambdaHandler(c, {
      onPermanentFailure: async (r) => {
        poisoned.push(r.messageId);
      },
    });
    expect((await handler({ Records: [bad] })).batchItemFailures).toEqual([]);
    expect(poisoned).toEqual(["m-x"]);
  });
});

describe("inGroups", () => {
  test("runs a group in order and in parallel with other groups", async () => {
    const log: string[] = [];
    await inGroups(
      ["a1", "b1", "a2", "b2"],
      (x) => x[0],
      async (x) => {
        log.push(`${x}>`);
        await Bun.sleep(x.startsWith("a") ? 10 : 1);
        log.push(`<${x}`);
        return true;
      },
      () => {},
    );
    expect(log.indexOf("<a1")).toBeLessThan(log.indexOf("a2>"));
    expect(log.indexOf("b1>")).toBeLessThan(log.indexOf("<a1")); // b did not wait for a
  });
});
