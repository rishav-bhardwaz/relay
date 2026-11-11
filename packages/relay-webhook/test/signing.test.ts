import { describe, expect, test } from "bun:test";
import {
  generateSecret,
  sign,
  signatureHeaders,
  verify,
  WebhookVerificationError,
} from "../src/signing.ts";

describe("Standard Webhooks signing", () => {
  test("matches the reference implementation's published test vector", () => {
    const secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    expect(sign(secret, "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, '{"test": 2432232314}')).toBe(
      "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    );
  });

  const secret = generateSecret();
  const body = JSON.stringify({ hello: "world" });
  const now = Date.UTC(2026, 10, 15);
  const at = Math.floor(now / 1000);
  const opts = { now: () => now };

  test("verifies what it signs and returns the id", () => {
    const headers = signatureHeaders([secret], "msg_1", body, at);
    expect(verify(body, headers, [secret], opts)).toEqual({ id: "msg_1", timestamp: at });
    expect(verify(body, new Headers(headers), [secret], opts).id).toBe("msg_1");
  });

  test("rotation: signed with old and new, verified by either", () => {
    const next = generateSecret();
    const headers = signatureHeaders([secret, next], "msg_1", body, at);
    expect(headers["webhook-signature"]!.split(" ")).toHaveLength(2);
    expect(verify(body, headers, [next], opts).id).toBe("msg_1");
    expect(verify(body, headers, [secret], opts).id).toBe("msg_1");
  });

  test.each([
    ["a tampered body", (h: Record<string, string>) => [`${body} `, h]],
    ["a wrong secret", (h: Record<string, string>) => [body, h, [generateSecret()]]],
    [
      "a replayed old message",
      (h: Record<string, string>) => [body, { ...h, "webhook-timestamp": String(at - 301) }],
    ],
    ["missing headers", () => [body, {}]],
    [
      "a non-numeric timestamp",
      (h: Record<string, string>) => [body, { ...h, "webhook-timestamp": "soon" }],
    ],
  ] as const)("rejects %s", (_, mutate) => {
    const headers = signatureHeaders([secret], "msg_1", body, at);
    const [b, h, secrets = [secret]] = mutate(headers) as [
      string,
      Record<string, string>,
      string[]?,
    ];
    expect(() => verify(b, h, secrets, opts)).toThrow(WebhookVerificationError);
  });

  test("needs a secret to sign", () => {
    expect(() => signatureHeaders([], "msg_1", body)).toThrow(TypeError);
  });
});
