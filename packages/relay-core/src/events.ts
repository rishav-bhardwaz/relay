import type { z } from "zod";
import { EventValidationError } from "./errors.js";

export interface EventOptions<P> {
  /**
   * The ordering key. Messages with the same key are delivered in publish
   * order; different keys flow in parallel. Typically an aggregate id.
   */
  key?: (payload: P) => string;
  description?: string;
}

export interface EventDefinition<S extends z.ZodType = z.ZodType> {
  readonly name: string;
  readonly version: number;
  /** `name@vN` - what travels on the wire and routes to handlers. */
  readonly type: string;
  readonly schema: S;
  readonly description: string;
  keyOf(payload: z.output<S>): string | null;
  parse(payload: unknown): z.output<S>;
}

export type PayloadOf<E> = E extends EventDefinition<infer S> ? z.output<S> : never;
export type InputOf<E> = E extends EventDefinition<infer S> ? z.input<S> : never;

const NAME = /^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$/;

/**
 * Declare an event once and share it between producer and consumer:
 *
 *   export const OrderPaid = defineEvent("order.paid", 1, z.object({ orderId: z.string() }), {
 *     key: (p) => p.orderId,
 *   });
 *
 * A breaking change to the payload is a new version, not an edit: v1 and v2
 * coexist until every consumer has moved.
 */
export function defineEvent<S extends z.ZodType>(
  name: string,
  version: number,
  schema: S,
  options: EventOptions<z.output<S>> = {},
): EventDefinition<S> {
  if (!NAME.test(name)) {
    throw new TypeError(`event name '${name}' must look like 'domain.event' in snake_case`);
  }
  if (!Number.isInteger(version) || version < 1) {
    throw new TypeError(`${name}: version must be a positive integer`);
  }
  const type = `${name}@v${version}`;
  return Object.freeze({
    name,
    version,
    type,
    schema,
    description: options.description ?? "",
    keyOf: (payload: z.output<S>) => (options.key ? options.key(payload) : null),
    parse(payload: unknown): z.output<S> {
      const result = schema.safeParse(payload);
      if (!result.success) {
        throw new EventValidationError(
          type,
          result.error.issues.map((i) => `${i.path.join(".") || "(root)"}: ${i.message}`),
        );
      }
      return result.data;
    },
  });
}

/** Every event a process knows, by wire type. Duplicates are a bug, not "last wins". */
export class EventRegistry {
  readonly #byType = new Map<string, EventDefinition>();

  constructor(events: Iterable<EventDefinition> = []) {
    for (const event of events) this.add(event);
  }

  add(event: EventDefinition): this {
    const existing = this.#byType.get(event.type);
    if (existing && existing !== event) throw new TypeError(`${event.type} is defined twice`);
    this.#byType.set(event.type, event);
    return this;
  }

  get(type: string): EventDefinition | undefined {
    return this.#byType.get(type);
  }

  has(type: string): boolean {
    return this.#byType.has(type);
  }

  [Symbol.iterator](): IterableIterator<EventDefinition> {
    return this.#byType.values();
  }
}
