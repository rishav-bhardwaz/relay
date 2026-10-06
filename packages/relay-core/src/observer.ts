import type { Envelope } from "./envelope.js";

/**
 * Lifecycle hooks for logging, metrics and tracing. Every hook is optional
 * and must not throw; relay calls them synchronously on the hot path.
 */
export interface RelayObserver {
  published?(envelope: Envelope): void;
  publishDeduplicated?(envelope: Envelope): void;
  /** `ageMs`: from publish to confirmed delivery. */
  delivered?(envelope: Envelope, attempt: number, ageMs: number): void;
  retryScheduled?(envelope: Envelope, attempt: number, error: string, delayMs: number): void;
  deadLettered?(envelope: Envelope, attempt: number, error: string): void;
  consumed?(envelope: Envelope, consumer: string, durationMs: number): void;
  duplicateSkipped?(envelope: Envelope, consumer: string): void;
  consumeFailed?(envelope: Envelope, consumer: string, error: unknown): void;
  error?(error: unknown, context: string): void;
}

/** Fan one set of hooks out to many observers; a throwing observer is isolated. */
export function combineObservers(...observers: (RelayObserver | undefined)[]): RelayObserver {
  const present = observers.filter((o): o is RelayObserver => o !== undefined);
  const hook =
    <K extends keyof RelayObserver>(name: K) =>
    (...args: Parameters<NonNullable<RelayObserver[K]>>) => {
      for (const observer of present) {
        const fn = observer[name] as ((...a: unknown[]) => void) | undefined;
        try {
          fn?.apply(observer, args);
        } catch {
          // an observer must never break delivery
        }
      }
    };
  return {
    published: hook("published"),
    publishDeduplicated: hook("publishDeduplicated"),
    delivered: hook("delivered"),
    retryScheduled: hook("retryScheduled"),
    deadLettered: hook("deadLettered"),
    consumed: hook("consumed"),
    duplicateSkipped: hook("duplicateSkipped"),
    consumeFailed: hook("consumeFailed"),
    error: hook("error"),
  };
}
