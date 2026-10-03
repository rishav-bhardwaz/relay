import { MalformedMessageError } from "./errors.js";

/**
 * What travels between services. Transports serialize it as-is, so a message
 * read from SQS, BullMQ or a webhook body is the same object.
 */
export interface Envelope<P = unknown> {
  /** UUIDv7, assigned at publish. The deduplication key end to end. */
  id: string;
  /** `name@vN` of the event definition. */
  type: string;
  /** Ordering key, or null when order does not matter. */
  key: string | null;
  payload: P;
  /** Free-form string metadata: trace context, tenant, correlation ids. */
  headers: Record<string, string>;
  /** When the business fact happened (ISO 8601). */
  occurredAt: string;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function encodeEnvelope(envelope: Envelope): string {
  return JSON.stringify(envelope);
}

/** Parse and shape-check an envelope from the wire. Throws MalformedMessageError. */
export function decodeEnvelope(raw: string | Uint8Array | unknown): Envelope {
  let value: unknown = raw;
  if (typeof raw === "string" || raw instanceof Uint8Array) {
    const text = typeof raw === "string" ? raw : new TextDecoder().decode(raw);
    try {
      value = JSON.parse(text);
    } catch {
      throw new MalformedMessageError("message body is not JSON");
    }
  }
  if (typeof value !== "object" || value === null) {
    throw new MalformedMessageError("message body is not an object");
  }
  const v = value as Record<string, unknown>;
  const problems: string[] = [];
  if (typeof v.id !== "string" || !UUID.test(v.id)) problems.push("id");
  if (typeof v.type !== "string" || !v.type.includes("@v")) problems.push("type");
  if (!(v.key === null || typeof v.key === "string")) problems.push("key");
  if (!("payload" in v)) problems.push("payload");
  if (typeof v.occurredAt !== "string" || Number.isNaN(Date.parse(v.occurredAt))) {
    problems.push("occurredAt");
  }
  const headers = v.headers ?? {};
  if (
    typeof headers !== "object" ||
    headers === null ||
    Object.values(headers).some((h) => typeof h !== "string")
  ) {
    problems.push("headers");
  }
  if (problems.length > 0) {
    throw new MalformedMessageError(`not a relay envelope (bad: ${problems.join(", ")})`);
  }
  return {
    id: v.id as string,
    type: v.type as string,
    key: v.key as string | null,
    payload: v.payload,
    headers: headers as Record<string, string>,
    occurredAt: v.occurredAt as string,
  };
}
