import {
  type Envelope,
  errorMessage,
  type SendResult,
  type Transport,
} from "@rishav-bhardwaz/relay-core";
import type { JobsOptions, Queue } from "bullmq";

export interface BullMqTransportOptions {
  /** One queue, or pick one per message. */
  queue: Queue | ((envelope: Envelope) => Queue);
  name?: string;
  /** Merged over relay's defaults: 8 attempts, jittered exponential back-off. */
  jobOptions?: JobsOptions;
}

export const DEFAULT_JOB_OPTIONS: JobsOptions = {
  attempts: 8,
  backoff: { type: "exponential", delay: 1_000, jitter: 1 },
  removeOnComplete: { age: 24 * 3600, count: 10_000 },
  removeOnFail: { age: 14 * 24 * 3600 },
};

/**
 * Enqueues each envelope as a job named after its type. The job id is the
 * envelope id, so a resend while the first job still exists is a no-op in
 * Redis; after the job is removed, the consumer's inbox catches it.
 *
 * Ordering: open-source BullMQ has no per-key groups, and retries re-enter the
 * queue out of order. Delivery here is unordered - use SQS FIFO where
 * per-key order matters.
 */
export class BullMqTransport implements Transport {
  readonly name: string;
  readonly #queue: (envelope: Envelope) => Queue;
  readonly #jobOptions: JobsOptions;

  constructor(options: BullMqTransportOptions) {
    const queue = options.queue;
    this.#queue = typeof queue === "function" ? queue : () => queue;
    this.#jobOptions = { ...DEFAULT_JOB_OPTIONS, ...options.jobOptions };
    this.name = options.name ?? "bullmq";
  }

  async send(batch: readonly Envelope[]): Promise<SendResult[]> {
    const byQueue = new Map<Queue, Envelope[]>();
    for (const envelope of batch) {
      const queue = this.#queue(envelope);
      byQueue.set(queue, [...(byQueue.get(queue) ?? []), envelope]);
    }
    const results = await Promise.all(
      [...byQueue].map(async ([queue, envelopes]): Promise<SendResult[]> => {
        try {
          // addBulk is one MULTI: the whole batch lands, or none of it does.
          await queue.addBulk(
            envelopes.map((envelope) => ({
              name: envelope.type,
              data: envelope,
              opts: { ...this.#jobOptions, jobId: envelope.id },
            })),
          );
          return envelopes.map((e) => ({ id: e.id, ok: true }));
        } catch (error) {
          const reason = `${queue.name}: ${errorMessage(error)}`;
          return envelopes.map((e) => ({ id: e.id, ok: false, error: reason }));
        }
      }),
    );
    return results.flat();
  }
}
