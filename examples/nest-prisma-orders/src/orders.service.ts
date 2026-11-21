import { Inject, Injectable } from "@nestjs/common";
import { Outbox } from "@rishav-bhardwaz/relay-core";
import { prismaSql } from "@rishav-bhardwaz/relay-prisma";
import { OrderPaid } from "./events.ts";
import { PrismaService } from "./prisma.service.ts";

@Injectable()
export class OrdersService {
  constructor(
    @Inject(PrismaService) private readonly prisma: PrismaService,
    @Inject(Outbox) private readonly outbox: Outbox,
  ) {}

  create(id: string, amountPaise: number) {
    return this.prisma.order.create({ data: { id, amountPaise } });
  }

  /**
   * The status change and the event commit together. If this transaction
   * rolls back, no event exists; if it commits, the event will be delivered.
   */
  pay(id: string) {
    return this.prisma.$transaction(async (tx) => {
      const order = await tx.order.update({
        where: { id, status: "PENDING" },
        data: { status: "PAID" },
      });
      await this.outbox.publish(prismaSql(tx), OrderPaid, {
        orderId: order.id,
        amountPaise: order.amountPaise,
      });
      return order;
    });
  }
}
