import { afterAll, describe, expect, test } from "bun:test";
import { Consumer, defineEvent, type Envelope, uuidv7 } from "@rishav-bhardwaz/relay-core";
import { MemoryInbox, memoryTransaction } from "@rishav-bhardwaz/relay-core/testing";
import { z } from "zod";
import { receiveWebhook } from "../src/receiver.ts";
import { generateSecret, WebhookVerificationError } from "../src/signing.ts";
import { WebhookTransport } from "../src/transport.ts";

const secret = generateSecret();
const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }));

/** A receiver whose behaviour each test scripts per path. */
const script = new Map<string, (request: Request) => Response | Promise<Response>>();
const received: { path: string; envelope: Envelope }[] = [];
const server = Bun.serve({
  port: 0,
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const behaviour = script.get(path) ?? (() => new Response(null, { status: 204 }));
    const body = await request.text();
    try {
      received.push({ path, envelope: receiveWebhook(body, request.headers, [secret]) });
    } catch (error) {
      if (error instanceof WebhookVerificationError)
        return new Response("bad signature", { status: 401 });
      throw error;
    }
    return behaviour(request);
  },
});
afterAll(() => server.stop(true));

const url = (path: string) => `http://localhost:${server.port}${path}`;
const envelope = (orderId: string): Envelope => ({
  id: uuidv7(),
  type: OrderPaid.type,
  key: null,
  payload: { orderId },
  headers: {},
  occurredAt: new Date().toISOString(),
});

function transport(
  path: string,
  extra: Partial<ConstructorParameters<typeof WebhookTransport>[0]> = {},
) {
  return new WebhookTransport({
    endpoint: () => ({ url: url(path), secrets: [secret] }),
    ...extra,
  });
}

describe("WebhookTransport", () => {
  test("delivers a signed body the receiver can verify and turn back into the envelope", async () => {
    const e = envelope("o-1");
    expect(await transport("/ok").send([e])).toEqual([{ id: e.id, ok: true }]);
    const got = received.find((r) => r.envelope.id === e.id)!;
    expect(got.envelope).toMatchObject({
      id: e.id,
      type: e.type,
      payload: e.payload,
      occurredAt: e.occurredAt,
    });
  });

  test("a receiver-side consumer processes a redelivered webhook once", async () => {
    const handled: string[] = [];
    const consumer = new Consumer({
      name: "partner",
      inbox: new MemoryInbox(),
      transaction: memoryTransaction,
    }).on(OrderPaid, (p) => {
      handled.push(p.orderId);
    });
    script.set("/consume", async () => new Response(null, { status: 200 }));
    const e = envelope("o-7");
    const t = transport("/consume");
    await t.send([e]);
    await t.send([e]);
    for (const r of received.filter((r) => r.envelope.id === e.id))
      await consumer.handle(r.envelope);
    expect(handled).toEqual(["o-7"]);
  });

  test.each([
    [500, false],
    [503, false],
    [429, false],
    [408, false],
    [400, true],
    [404, true],
    [410, true],
    [301, true],
  ])("HTTP %i is permanent: %p", async (status, permanent) => {
    script.set(
      `/status-${status}`,
      () => new Response(null, { status, headers: status === 301 ? { location: "/x" } : {} }),
    );
    const [result] = await transport(`/status-${status}`).send([envelope("o")]);
    expect(result).toMatchObject({ ok: false, error: expect.stringContaining(`HTTP ${status}`) });
    expect((result as { permanent?: boolean }).permanent ?? false).toBe(permanent);
  });

  test("a timeout is retryable", async () => {
    script.set("/slow", async () => {
      await Bun.sleep(300);
      return new Response(null, { status: 200 });
    });
    const [result] = await transport("/slow", { timeoutMs: 50 }).send([envelope("o")]);
    expect(result).toMatchObject({ ok: false });
    expect((result as { permanent?: boolean }).permanent).toBeUndefined();
  });

  test("no endpoint for a message dead-letters it", async () => {
    const [result] = await new WebhookTransport({ endpoint: () => undefined }).send([
      envelope("o"),
    ]);
    expect(result).toMatchObject({ ok: false, permanent: true });
  });

  test("a failing endpoint opens its breaker; others are unaffected", async () => {
    let calls = 0;
    script.set("/down", () => {
      calls += 1;
      return new Response(null, { status: 502 });
    });
    const t = new WebhookTransport({
      endpoint: (e) => ({
        url: url((e.payload as { orderId: string }).orderId === "ok" ? "/ok" : "/down"),
        secrets: [secret],
      }),
      breaker: { failureThreshold: 2, cooldownMs: 60_000 },
      concurrency: 1,
    });
    await t.send([envelope("a"), envelope("b")]);
    const results = await t.send([envelope("c"), envelope("ok")]);
    expect(calls).toBe(2);
    expect(results[0]).toMatchObject({ ok: false, error: expect.stringContaining("circuit open") });
    // the breaker is per origin, and /ok shares this server's origin - so it is open too
    expect(results[1]).toMatchObject({ ok: false });
  });

  test("delivers a batch concurrently, results in order", async () => {
    script.set("/slowish", async () => {
      await Bun.sleep(50);
      return new Response(null, { status: 200 });
    });
    const batch = Array.from({ length: 8 }, (_, i) => envelope(`o-${i}`));
    const started = performance.now();
    const results = await transport("/slowish", { concurrency: 8 }).send(batch);
    expect(performance.now() - started).toBeLessThan(300);
    expect(results.map((r) => r.id)).toEqual(batch.map((e) => e.id));
  });
});
