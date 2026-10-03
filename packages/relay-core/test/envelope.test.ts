import { describe, expect, test } from "bun:test";
import { decodeEnvelope, type Envelope, encodeEnvelope } from "../src/envelope.ts";
import { MalformedMessageError } from "../src/errors.ts";
import { uuidv7 } from "../src/ids.ts";

const envelope: Envelope = {
  id: uuidv7(),
  type: "order.paid@v1",
  key: "o-1",
  payload: { orderId: "o-1" },
  headers: { traceparent: "00-abc-def-01" },
  occurredAt: new Date().toISOString(),
};

describe("envelope", () => {
  test("round-trips through the wire format", () => {
    expect(decodeEnvelope(encodeEnvelope(envelope))).toEqual(envelope);
    expect(decodeEnvelope(new TextEncoder().encode(encodeEnvelope(envelope)))).toEqual(envelope);
  });

  test("accepts an already-parsed object", () => {
    expect(decodeEnvelope(structuredClone(envelope))).toEqual(envelope);
  });

  test("missing headers decode as empty", () => {
    const { headers: _, ...rest } = envelope;
    expect(decodeEnvelope(JSON.stringify(rest)).headers).toEqual({});
  });

  test.each([
    ["not json", "{"],
    ["not an object", "42"],
    ["bad id", JSON.stringify({ ...envelope, id: "nope" })],
    ["bad type", JSON.stringify({ ...envelope, type: "order.paid" })],
    ["non-string header", JSON.stringify({ ...envelope, headers: { n: 1 } })],
    ["bad time", JSON.stringify({ ...envelope, occurredAt: "yesterday" })],
  ])("rejects %s", (_, raw) => {
    expect(() => decodeEnvelope(raw)).toThrow(MalformedMessageError);
  });
});
