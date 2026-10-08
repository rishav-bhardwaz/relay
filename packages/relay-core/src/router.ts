import type { Envelope } from "./envelope.js";
import type { Transport } from "./ports.js";

/**
 * Picks a transport per message. Patterns, most specific first:
 * `order.paid@v1`, `order.paid`, `order.*`, `*`.
 */
export class Router {
  readonly #routes: Map<string, Transport>;

  constructor(routes: Record<string, Transport> | Transport) {
    this.#routes = new Map(isTransport(routes) ? [["*", routes]] : Object.entries(routes));
  }

  route(envelope: Envelope): Transport | undefined {
    const name = envelope.type.slice(0, envelope.type.lastIndexOf("@v"));
    const exact = this.#routes.get(envelope.type) ?? this.#routes.get(name);
    if (exact) return exact;
    const parts = name.split(".");
    for (let i = parts.length - 1; i > 0; i--) {
      const wildcard = this.#routes.get(`${parts.slice(0, i).join(".")}.*`);
      if (wildcard) return wildcard;
    }
    return this.#routes.get("*");
  }

  transports(): Transport[] {
    return [...new Set(this.#routes.values())];
  }
}

function isTransport(value: unknown): value is Transport {
  return typeof (value as Transport).send === "function";
}
