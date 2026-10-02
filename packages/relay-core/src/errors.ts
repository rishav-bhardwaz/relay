/** Base class for everything relay throws on purpose. */
export class RelayError extends Error {
  override name = "RelayError";
}

/** A payload does not match its event definition. Never retried. */
export class EventValidationError extends RelayError {
  override name = "EventValidationError";
  constructor(
    readonly type: string,
    readonly issues: readonly string[],
  ) {
    super(`${type}: ${issues.join("; ")}`);
  }
}

/** A message names an event this process has no definition for. */
export class UnknownEventError extends RelayError {
  override name = "UnknownEventError";
  constructor(readonly type: string) {
    super(`no definition registered for ${type}`);
  }
}

/** A message on the wire is not a relay envelope. Never retried. */
export class MalformedMessageError extends RelayError {
  override name = "MalformedMessageError";
}

/**
 * Throw from a handler to say "retrying cannot help": the message goes to the
 * dead-letter path immediately instead of burning its remaining attempts.
 */
export class PermanentError extends RelayError {
  override name = "PermanentError";
}

/** Errors that no retry can fix. */
export function isPermanent(error: unknown): boolean {
  return (
    error instanceof PermanentError ||
    error instanceof EventValidationError ||
    error instanceof UnknownEventError ||
    error instanceof MalformedMessageError
  );
}

export function errorMessage(error: unknown): string {
  if (error instanceof Error) return `${error.name}: ${error.message}`;
  return String(error);
}
