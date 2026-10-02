import { describe, expect, test } from "bun:test";
import { z } from "zod";
import { EventValidationError } from "../src/errors.ts";
import { defineEvent, EventRegistry } from "../src/events.ts";

const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number().int().nonnegative() }),
  { key: (p) => p.orderId },
);

describe("defineEvent", () => {
  test("names the wire type name@vN", () => {
    expect(OrderPaid.type).toBe("order.paid@v1");
  });

  test("derives the ordering key from the payload", () => {
    expect(OrderPaid.keyOf({ orderId: "o-1", amountPaise: 100 })).toBe("o-1");
    const Unordered = defineEvent("cache.flushed", 1, z.object({}));
    expect(Unordered.keyOf({})).toBeNull();
  });

  test("parse reports every issue with its path", () => {
    try {
      OrderPaid.parse({ orderId: 7, amountPaise: -1 });
      throw new Error("unreachable");
    } catch (error) {
      expect(error).toBeInstanceOf(EventValidationError);
      expect((error as EventValidationError).issues).toHaveLength(2);
      expect((error as Error).message).toContain("orderId");
      expect((error as Error).message).toContain("amountPaise");
    }
  });

  test.each(["OrderPaid", "order", "order.Paid", "order..paid", "order.paid-v2"])(
    "rejects the name %p",
    (name) => {
      expect(() => defineEvent(name, 1, z.object({}))).toThrow(TypeError);
    },
  );

  test("rejects versions below 1", () => {
    expect(() => defineEvent("order.paid", 0, z.object({}))).toThrow(TypeError);
  });
});

describe("EventRegistry", () => {
  test("looks events up by wire type", () => {
    const registry = new EventRegistry([OrderPaid]);
    expect(registry.get("order.paid@v1")).toBe(OrderPaid);
    expect(registry.has("order.paid@v2")).toBe(false);
  });

  test("two different definitions of one type is an error", () => {
    const clash = defineEvent("order.paid", 1, z.object({}));
    expect(() => new EventRegistry([OrderPaid, clash])).toThrow("defined twice");
  });

  test("registering the same definition twice is harmless", () => {
    expect(() => new EventRegistry([OrderPaid, OrderPaid])).not.toThrow();
  });
});
