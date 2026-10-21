import { type Consumer, isPermanent } from "@rishav-bhardwaz/relay-core";
import { inGroups } from "./groups.js";

/** The parts of an SQS Lambda event relay reads. Structural: no aws-lambda types needed. */
export interface SqsRecord {
  messageId: string;
  body: string;
  attributes: { MessageGroupId?: string; ApproximateReceiveCount?: string };
}
export interface SqsEvent {
  Records: SqsRecord[];
}
export interface SqsBatchResponse {
  batchItemFailures: { itemIdentifier: string }[];
}

export interface SqsLambdaOptions {
  /**
   * Called for a message that can never succeed. Resolve to drop it from the
   * batch (after you stored it somewhere); without this hook it is reported
   * as failed and the queue's redrive policy dead-letters it.
   */
  onPermanentFailure?: (record: SqsRecord, error: unknown) => Promise<void>;
  onError?: (record: SqsRecord, error: unknown) => void;
}

/**
 * A Lambda handler for an SQS event source with ReportBatchItemFailures on.
 * Only failed records are retried; on FIFO queues a failure also fails the
 * rest of its message group in the batch, as AWS requires to keep order.
 */
export function sqsLambdaHandler(
  consumer: Consumer,
  options: SqsLambdaOptions = {},
): (event: SqsEvent) => Promise<SqsBatchResponse> {
  return async (event) => {
    const failures: string[] = [];
    await inGroups(
      event.Records,
      (r) => r.attributes.MessageGroupId,
      async (record) => {
        try {
          await consumer.handle(record.body);
          return true;
        } catch (error) {
          if (isPermanent(error) && options.onPermanentFailure) {
            await options.onPermanentFailure(record, error);
            return true;
          }
          options.onError?.(record, error);
          failures.push(record.messageId);
          return false;
        }
      },
      (skipped) => failures.push(skipped.messageId),
    );
    return { batchItemFailures: failures.map((itemIdentifier) => ({ itemIdentifier })) };
  };
}
