import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  type Tracer,
  trace,
} from "@opentelemetry/api";
import type { ConsumeMiddleware, ConsumeOutcome } from "@rishav-bhardwaz/relay-core";

/**
 * For `new Outbox({ headers: otelHeaders })`: writes the active trace context
 * (W3C `traceparent`/`tracestate`, plus baggage if configured) into every
 * envelope, so the consumer's span joins the publishing request's trace -
 * across the database, the relay worker and the broker.
 */
export function otelHeaders(): Record<string, string> {
  const carrier: Record<string, string> = {};
  propagation.inject(context.active(), carrier);
  return carrier;
}

export interface TracingOptions {
  tracer?: Tracer;
  /** Messaging system attribute, e.g. "aws_sqs". Default "relay". */
  system?: string;
}

/**
 * Consumer middleware: one CONSUMER span per message, parented to the
 * publisher's context from the envelope headers, with the outcome recorded.
 * Handler work inside it (Prisma, HTTP) nests under it automatically.
 */
export function otelMiddleware(options: TracingOptions = {}): ConsumeMiddleware {
  const tracer = options.tracer ?? trace.getTracer("@rishav-bhardwaz/relay-otel");
  const system = options.system ?? "relay";
  return (envelope, next) => {
    const parent = propagation.extract(context.active(), envelope.headers);
    return tracer.startActiveSpan(
      `process ${envelope.type}`,
      {
        kind: SpanKind.CONSUMER,
        attributes: {
          "messaging.system": system,
          "messaging.operation.type": "process",
          "messaging.message.id": envelope.id,
          "relay.event.type": envelope.type,
          ...(envelope.key ? { "relay.event.key": envelope.key } : {}),
        },
      },
      parent,
      async (span): Promise<ConsumeOutcome> => {
        try {
          const outcome = await next();
          span.setAttribute("relay.outcome", outcome);
          return outcome;
        } catch (error) {
          span.recordException(error as Error);
          span.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error).message });
          throw error;
        } finally {
          span.end();
        }
      },
    );
  };
}
