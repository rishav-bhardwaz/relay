import { Inject, SetMetadata } from "@nestjs/common";
import type { EventDefinition } from "@rishav-bhardwaz/relay-core";
import { RELAY_CONSUMER, RELAY_HANDLER, RELAY_WORKER } from "./tokens.js";

/**
 * Mark a provider method as the handler for an event. It runs inside the
 * consumer's transaction, once per message however often it is delivered:
 *
 *   @OnRelayEvent(OrderPaid)
 *   async sendReceipt(payload: PayloadOf<typeof OrderPaid>, { tx }: HandlerContext) { ... }
 */
export const OnRelayEvent = (event: EventDefinition): MethodDecorator =>
  SetMetadata(RELAY_HANDLER, event);

/** Inject the RelayWorker (null when this process runs none). */
export const InjectRelayWorker = (): ParameterDecorator => Inject(RELAY_WORKER);

/** Inject the Consumer (null when no consumer is configured). */
export const InjectRelayConsumer = (): ParameterDecorator => Inject(RELAY_CONSUMER);
