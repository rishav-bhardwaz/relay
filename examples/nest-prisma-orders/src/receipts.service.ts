import { Injectable } from "@nestjs/common";
import type { HandlerContext, PayloadOf } from "@rishav-bhardwaz/relay-core";
import { OnRelayEvent } from "@rishav-bhardwaz/relay-nestjs";
import { prismaClientOf } from "@rishav-bhardwaz/relay-prisma";
import { OrderPaid } from "./events.ts";
import type { PrismaClient } from "./generated/prisma/client.ts";

@Injectable()
export class ReceiptsService {
  /**
   * Runs once per order however often SQS delivers the event: the receipt
   * and the inbox row commit in the same transaction.
   */
  @OnRelayEvent(OrderPaid)
  async onOrderPaid(payload: PayloadOf<typeof OrderPaid>, { tx }: HandlerContext) {
    await prismaClientOf<PrismaClient>(tx).receipt.create({ data: { orderId: payload.orderId } });
  }
}
