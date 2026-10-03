export interface RetryPolicyOptions {
  /** Attempts in total, the first included. After the last one: dead letter. */
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
}

/**
 * Exponential backoff with full jitter (AWS Architecture Blog, 2015): the
 * delay is uniform in [0, min(max, base * 2^(n-1))]. Full jitter spreads a
 * burst of failures out instead of retrying it as a burst.
 */
export class RetryPolicy {
  readonly maxAttempts: number;
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;

  constructor(
    options: RetryPolicyOptions = {},
    private readonly random: () => number = Math.random,
  ) {
    this.maxAttempts = options.maxAttempts ?? 10;
    this.baseDelayMs = options.baseDelayMs ?? 1_000;
    this.maxDelayMs = options.maxDelayMs ?? 15 * 60_000;
    if (this.maxAttempts < 1) throw new RangeError("maxAttempts must be >= 1");
  }

  /** The delay before attempt `attempt + 1`, or null when attempts are exhausted. */
  delayAfter(attempt: number): number | null {
    if (attempt >= this.maxAttempts) return null;
    const ceiling = Math.min(this.maxDelayMs, this.baseDelayMs * 2 ** Math.max(0, attempt - 1));
    return Math.floor(this.random() * ceiling);
  }
}
