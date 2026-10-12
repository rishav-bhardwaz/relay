import { defineEvent } from "@rishav-bhardwaz/relay-core";
import { z } from "zod";

export const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number().int() }),
  { key: (p) => p.orderId },
);
export const UserSignedUp = defineEvent("user.signed_up", 1, z.object({ userId: z.string() }));
