import { describe, expect, test } from "bun:test";
import { CircuitBreaker } from "../src/breaker.ts";

describe("CircuitBreaker", () => {
  const clock = { now: 0 };
  const make = () =>
    new CircuitBreaker({ failureThreshold: 3, cooldownMs: 1_000, now: () => clock.now });

  test("opens after consecutive failures; a success resets the count", () => {
    const b = make();
    b.failure();
    b.failure();
    b.success();
    b.failure();
    b.failure();
    expect(b.state).toBe("closed");
    b.failure();
    expect(b.state).toBe("open");
    expect(b.tryAcquire()).toBe(false);
  });

  test("after the cool-down one trial goes through; its result decides", () => {
    clock.now = 0;
    const b = make();
    for (let i = 0; i < 3; i++) b.failure();
    clock.now = 1_000;
    expect(b.state).toBe("half-open");
    expect(b.tryAcquire()).toBe(true);
    expect(b.tryAcquire()).toBe(false); // only one trial
    b.failure();
    expect(b.state).toBe("open"); // failed trial: open again, fresh cool-down
    clock.now = 2_000;
    expect(b.tryAcquire()).toBe(true);
    b.success();
    expect(b.state).toBe("closed");
  });
});
