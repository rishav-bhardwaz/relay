import {
  type Envelope,
  errorMessage,
  type SendResult,
  type Transport,
} from "@rishav-bhardwaz/relay-core";
import { BreakerRegistry, type CircuitBreakerOptions } from "./breaker.js";
import { signatureHeaders } from "./signing.js";

export interface WebhookEndpoint {
  url: string;
  /** Active signing secrets; more than one during rotation. */
  secrets: readonly string[];
  headers?: Record<string, string>;
}

export interface WebhookTransportOptions {
  /** Where a message goes: one endpoint, or undefined to dead-letter it. */
  endpoint: (
    envelope: Envelope,
  ) => WebhookEndpoint | undefined | Promise<WebhookEndpoint | undefined>;
  timeoutMs?: number;
  /** Deliveries in flight at once, per batch. */
  concurrency?: number;
  breaker?: CircuitBreakerOptions;
  fetch?: typeof fetch;
  name?: string;
}

/** The JSON body a receiver gets. `id` repeats the webhook-id header. */
export function webhookBody(envelope: Envelope): string {
  return JSON.stringify({
    id: envelope.id,
    type: envelope.type,
    timestamp: envelope.occurredAt,
    data: envelope.payload,
  });
}

// 408 Request Timeout, 409 Conflict, 425 Too Early, 429 Too Many Requests:
// client errors that mean "later", not "never".
const RETRYABLE_4XX = new Set([408, 409, 425, 429]);

/**
 * Delivers each message as a signed POST. 2xx is delivered; 5xx, timeouts,
 * network errors and the retryable 4xx are retried by the relay worker; any
 * other 4xx (the receiver rejected the message itself) is permanent.
 */
export class WebhookTransport implements Transport {
  readonly name: string;
  readonly #o: WebhookTransportOptions;
  readonly #breakers: BreakerRegistry;
  readonly #fetch: typeof fetch;

  constructor(options: WebhookTransportOptions) {
    this.#o = options;
    this.#breakers = new BreakerRegistry(options.breaker);
    this.#fetch = options.fetch ?? globalThis.fetch;
    this.name = options.name ?? "webhook";
  }

  async send(batch: readonly Envelope[]): Promise<SendResult[]> {
    const results: SendResult[] = new Array(batch.length);
    let next = 0;
    const lane = async () => {
      while (next < batch.length) {
        const index = next++;
        results[index] = await this.#deliver(batch[index]!);
      }
    };
    const lanes = Math.max(1, Math.min(this.#o.concurrency ?? 8, batch.length));
    await Promise.all(Array.from({ length: lanes }, lane));
    return results;
  }

  async #deliver(envelope: Envelope): Promise<SendResult> {
    const id = envelope.id;
    let endpoint: WebhookEndpoint | undefined;
    try {
      endpoint = await this.#o.endpoint(envelope);
    } catch (error) {
      return { id, ok: false, error: `endpoint lookup: ${errorMessage(error)}` };
    }
    if (!endpoint)
      return { id, ok: false, error: `no webhook endpoint for ${envelope.type}`, permanent: true };

    const breaker = this.#breakers.for(new URL(endpoint.url).origin);
    if (!breaker.tryAcquire())
      return { id, ok: false, error: `circuit open for ${new URL(endpoint.url).origin}` };

    const body = webhookBody(envelope);
    try {
      const response = await this.#fetch(endpoint.url, {
        method: "POST",
        body,
        headers: {
          "content-type": "application/json",
          "user-agent": "relay-webhooks/1",
          ...endpoint.headers,
          ...signatureHeaders(endpoint.secrets, id, body),
        },
        signal: AbortSignal.timeout(this.#o.timeoutMs ?? 10_000),
        redirect: "manual", // a redirect is a misconfiguration, not a success
      });
      await response.body?.cancel();
      if (response.ok) {
        breaker.success();
        return { id, ok: true };
      }
      const status = response.status;
      if (status >= 500 || RETRYABLE_4XX.has(status)) breaker.failure();
      else breaker.success(); // the server is up; it just refused this message
      const permanent = status >= 300 && status < 500 && !RETRYABLE_4XX.has(status);
      return { id, ok: false, error: `HTTP ${status} from ${endpoint.url}`, permanent };
    } catch (error) {
      breaker.failure();
      return { id, ok: false, error: `${endpoint.url}: ${errorMessage(error)}` };
    }
  }
}
