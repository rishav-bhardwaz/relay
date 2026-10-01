import { beforeEach, describe, expect, test } from "bun:test";
import { createUuidv7, uuidv7Time } from "../src/ids.ts";

let uuidv7 = createUuidv7();
beforeEach(() => {
  uuidv7 = createUuidv7();
});

describe("uuidv7", () => {
  test("is a version 7, variant 1 uuid", () => {
    const id = uuidv7();
    expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  test("encodes its creation time", () => {
    const at = Date.UTC(2026, 9, 1, 12, 0, 0, 123);
    expect(uuidv7Time(uuidv7(at)).getTime()).toBe(at);
  });

  test("is strictly increasing within a process, even inside one millisecond", () => {
    const at = Date.now();
    const ids = Array.from({ length: 5_000 }, () => uuidv7(at));
    expect([...ids].sort()).toEqual(ids);
    expect(new Set(ids).size).toBe(ids.length);
  });

  test("never goes backwards when the clock does", () => {
    const later = uuidv7(Date.now() + 10_000);
    expect(uuidv7(Date.now()) > later).toBe(true);
  });

  test("a full counter borrows the next millisecond", () => {
    const at = Date.UTC(2026, 9, 1);
    const ids = Array.from({ length: 9_000 }, () => uuidv7(at));
    expect(uuidv7Time(ids.at(-1)!).getTime()).toBeGreaterThan(at);
    expect([...ids].sort()).toEqual(ids);
  });
});
