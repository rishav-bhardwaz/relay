import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";

/**
 * Standard Webhooks (https://www.standardwebhooks.com): the signed content is
 * `${id}.${timestamp}.${body}`, HMAC-SHA256 with a base64 secret prefixed
 * `whsec_`, sent as `v1,<base64>`. Several space-separated signatures let a
 * sender rotate secrets without a window where receivers reject messages.
 */
export const HEADER_ID = "webhook-id";
export const HEADER_TIMESTAMP = "webhook-timestamp";
export const HEADER_SIGNATURE = "webhook-signature";

const PREFIX = "whsec_";

export class WebhookVerificationError extends Error {
  override name = "WebhookVerificationError";
}

export function generateSecret(): string {
  return PREFIX + randomBytes(32).toString("base64");
}

function key(secret: string): Buffer {
  return Buffer.from(secret.startsWith(PREFIX) ? secret.slice(PREFIX.length) : secret, "base64");
}

export function sign(secret: string, id: string, timestampSeconds: number, body: string): string {
  const mac = createHmac("sha256", key(secret))
    .update(`${id}.${timestampSeconds}.${body}`)
    .digest("base64");
  return `v1,${mac}`;
}

/** The three headers for a delivery, signed with every active secret. */
export function signatureHeaders(
  secrets: readonly string[],
  id: string,
  body: string,
  timestampSeconds: number = Math.floor(Date.now() / 1000),
): Record<string, string> {
  if (secrets.length === 0) throw new TypeError("at least one signing secret is required");
  return {
    [HEADER_ID]: id,
    [HEADER_TIMESTAMP]: String(timestampSeconds),
    [HEADER_SIGNATURE]: secrets.map((s) => sign(s, id, timestampSeconds, body)).join(" "),
  };
}

export interface VerifyOptions {
  /** Reject timestamps further than this from now (replay protection). Default 300. */
  toleranceSeconds?: number;
  now?: () => number;
}

type HeaderBag = Headers | Record<string, string | string[] | undefined>;

function header(headers: HeaderBag, name: string): string | undefined {
  if (headers instanceof Headers) return headers.get(name) ?? undefined;
  const value = headers[name] ?? headers[name.toLowerCase()];
  return Array.isArray(value) ? value[0] : value;
}

/**
 * Check a received webhook against any of `secrets`. Returns the message id
 * (use it to deduplicate); throws WebhookVerificationError otherwise. Pass
 * the raw body exactly as received - re-serialised JSON will not match.
 */
export function verify(
  body: string,
  headers: HeaderBag,
  secrets: readonly string[],
  options: VerifyOptions = {},
): { id: string; timestamp: number } {
  const id = header(headers, HEADER_ID);
  const timestamp = header(headers, HEADER_TIMESTAMP);
  const signatures = header(headers, HEADER_SIGNATURE);
  if (!id || !timestamp || !signatures)
    throw new WebhookVerificationError("missing webhook headers");
  const seconds = Number(timestamp);
  if (!Number.isInteger(seconds)) throw new WebhookVerificationError("invalid timestamp");
  const now = Math.floor((options.now ?? Date.now)() / 1000);
  const tolerance = options.toleranceSeconds ?? 300;
  if (Math.abs(now - seconds) > tolerance) {
    throw new WebhookVerificationError("timestamp outside the tolerance window");
  }
  const offered = signatures
    .split(" ")
    .filter((s) => s.startsWith("v1,"))
    .map((s) => Buffer.from(s.slice(3), "base64"));
  for (const secret of secrets) {
    const expected = Buffer.from(sign(secret, id, seconds, body).slice(3), "base64");
    if (offered.some((o) => o.length === expected.length && timingSafeEqual(o, expected))) {
      return { id, timestamp: seconds };
    }
  }
  throw new WebhookVerificationError("no matching signature");
}
