import type { Envelope } from "@rishav-bhardwaz/relay-core";
import { type VerifyOptions, verify, WebhookVerificationError } from "./signing.js";

type HeaderBag = Headers | Record<string, string | string[] | undefined>;

/**
 * Verify a relay webhook and turn it back into an envelope with the same id,
 * so a receiving service can hand it to its own relay Consumer and get
 * exactly-once processing across the HTTP hop too.
 */
export function receiveWebhook(
  rawBody: string,
  headers: HeaderBag,
  secrets: readonly string[],
  options?: VerifyOptions,
): Envelope {
  const { id } = verify(rawBody, headers, secrets, options);
  const body = JSON.parse(rawBody) as {
    id?: string;
    type?: string;
    timestamp?: string;
    data?: unknown;
  };
  if (body.id !== id || typeof body.type !== "string" || typeof body.timestamp !== "string") {
    throw new WebhookVerificationError("body does not match its headers");
  }
  return {
    id,
    type: body.type,
    key: null,
    payload: body.data,
    headers: {},
    occurredAt: body.timestamp,
  };
}
