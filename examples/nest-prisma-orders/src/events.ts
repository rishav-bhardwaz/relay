import { defineEvent } from "@rishav-bhardwaz/relay-core";
import { z } from "zod";

/** Shared by the publisher (orders) and the consumer (receipts). */
export const OrderPaid = defineEvent(
  "order.paid",
  1,
  z.object({ orderId: z.string(), amountPaise: z.number().int().positive() }),
  { key: (p) => p.orderId, description: "An order was paid in full." },
);
