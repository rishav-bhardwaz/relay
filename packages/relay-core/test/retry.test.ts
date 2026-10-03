import { describe, expect, test } from "bun:test";
import { RetryPolicy } from "../src/retry.ts";

describe("RetryPolicy", () => {
  test("the ceiling doubles per attempt (random = 1 shows the ceiling)", () => {
    const policy = new RetryPolicy({ baseDelayMs: 100, maxDelayMs: 10_000 }, () => 0.999_999);
    expect([1, 2, 3, 4].map((a) => policy.delayAfter(a))).toEqual([99, 199, 399, 799]);
  });

  test("never exceeds the maximum delay", () => {
    const policy = new RetryPolicy(
      { baseDelayMs: 1_000, maxDelayMs: 5_000, maxAttempts: 50 },
      () => 0.999_999,
    );
    expect(policy.delayAfter(40)).toBeLessThan(5_000);
  });

  test("full jitter: the delay can be anywhere down to zero", () => {
    const policy = new RetryPolicy({}, () => 0);
    expect(policy.delayAfter(5)).toBe(0);
  });

  test("returns null once attempts are exhausted", () => {
    const policy = new RetryPolicy({ maxAttempts: 3 });
    expect(policy.delayAfter(2)).not.toBeNull();
    expect(policy.delayAfter(3)).toBeNull();
  });

  test("needs at least one attempt", () => {
    expect(() => new RetryPolicy({ maxAttempts: 0 })).toThrow(RangeError);
  });
});
