import {
  type ConsumeOutcome,
  type Consumer,
  decodeEnvelope,
  errorMessage,
  isPermanent,
} from "@rishav-bhardwaz/relay-core";
import {
  type ConnectionOptions,
  type Job,
  UnrecoverableError,
  Worker,
  type WorkerOptions,
} from "bullmq";

export interface BullMqConsumerOptions extends Omit<WorkerOptions, "connection"> {
  queueName: string;
  connection: ConnectionOptions;
  consumer: Consumer;
}

/**
 * A BullMQ processor that runs a relay Consumer. Permanent failures (bad
 * payload, unknown type, PermanentError) become UnrecoverableError, so BullMQ
 * fails the job at once instead of spending its remaining attempts.
 */
export function relayProcessor(consumer: Consumer): (job: Job) => Promise<ConsumeOutcome> {
  return async (job) => {
    try {
      return await consumer.handle(decodeEnvelope(job.data));
    } catch (error) {
      if (isPermanent(error)) throw new UnrecoverableError(errorMessage(error));
      throw error;
    }
  };
}

/** A BullMQ Worker wired to a relay Consumer. Start/stop it like any Worker. */
export function createBullMqConsumer(options: BullMqConsumerOptions): Worker {
  const { queueName, connection, consumer, ...workerOptions } = options;
  return new Worker(queueName, relayProcessor(consumer), { connection, ...workerOptions });
}
