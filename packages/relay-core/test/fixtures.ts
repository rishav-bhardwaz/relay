import { z } from "zod";
import { defineEvent } from "../src/events.ts";

export const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number().int().nonnegative() }),
  { key: (p) => p.orderId },
);

export const UserSignedUp = defineEvent("user.signed_up", 1, z.object({ userId: z.string() }));

/** A clock tests can move by hand. */
export function fakeClock(start = Date.UTC(2026, 9, 1)) {
  const clock = { now: start, tick: (ms: number) => (clock.now += ms), fn: () => clock.now };
  return clock;
}
