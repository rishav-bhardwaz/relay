import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  type Message,
  ReceiveMessageCommand,
  SendMessageCommand,
  type SQSClient,
} from "@aws-sdk/client-sqs";
import { type Consumer, errorMessage, isPermanent, sleep } from "@rishav-bhardwaz/relay-core";
import { inGroups } from "./groups.js";

export interface SqsConsumerOptions {
  client: SQSClient;
  queueUrl: string;
  consumer: Consumer;
  /** Messages per receive, 1-10. */
  batchSize?: number;
  /** Long-poll wait, 0-20 seconds. */
  waitTimeSeconds?: number;
  /**
   * How long a received message stays invisible. While a handler runs relay
   * extends it every half period, so a slow handler is not redelivered
   * mid-flight. Default 60.
   */
  visibilityTimeoutSeconds?: number;
  /**
   * Where messages that can never succeed (bad payload, unknown type) go. Without
   * one they stay and are moved by the queue's redrive policy after
   * maxReceiveCount - slower, but nothing is lost either way.
   */
  deadLetterQueueUrl?: string;
  /** Visibility before a failed message is retried: base * 2^(receives-1), capped. */
  retryBaseSeconds?: number;
  retryMaxSeconds?: number;
  onError?: (error: unknown, message?: Message) => void;
}

/**
 * Long-polls a queue and feeds a relay Consumer. Deletes what was processed
 * or was a duplicate; backs off what failed; dead-letters what cannot work.
 */
export class SqsConsumer {
  readonly #o: Required<Omit<SqsConsumerOptions, "deadLetterQueueUrl" | "onError">> &
    Pick<SqsConsumerOptions, "deadLetterQueueUrl" | "onError">;
  #abort: AbortController | null = null;
  #loop: Promise<void> | null = null;

  constructor(options: SqsConsumerOptions) {
    this.#o = {
      batchSize: 10,
      waitTimeSeconds: 20,
      visibilityTimeoutSeconds: 60,
      retryBaseSeconds: 5,
      retryMaxSeconds: 900,
      ...options,
    };
  }

  get running(): boolean {
    return this.#loop !== null;
  }

  start(): void {
    if (this.#loop) return;
    const abort = new AbortController();
    this.#abort = abort;
    this.#loop = this.#run(abort.signal).finally(() => {
      this.#loop = null;
    });
  }

  /** Stop polling; messages in hand are finished first. */
  async stop(): Promise<void> {
    this.#abort?.abort();
    await this.#loop;
  }

  /** One receive-and-process round. Returns how many messages it received. */
  async poll(signal?: AbortSignal): Promise<number> {
    const { client, queueUrl } = this.#o;
    const received = await client.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: this.#o.batchSize,
        WaitTimeSeconds: this.#o.waitTimeSeconds,
        VisibilityTimeout: this.#o.visibilityTimeoutSeconds,
        MessageSystemAttributeNames: ["ApproximateReceiveCount", "MessageGroupId"],
      }),
      signal ? { abortSignal: signal } : {},
    );
    const messages = received.Messages ?? [];
    await inGroups(
      messages,
      (m) => m.Attributes?.MessageGroupId,
      (m) => this.#process(m),
      // Same back-off as the failed message ahead of it: both reappear
      // together and the older one is received first. Correct whether or not
      // the broker locks a group while its head is invisible.
      (m) => void this.#backOff(m),
    );
    return messages.length;
  }

  async #process(message: Message): Promise<boolean> {
    const stopHeartbeat = this.#heartbeat(message);
    try {
      await this.#o.consumer.handle(message.Body ?? "");
      await this.#delete(message);
      return true;
    } catch (error) {
      if (isPermanent(error) && this.#o.deadLetterQueueUrl) {
        await this.#deadLetter(message, error);
        return true; // removed from the group: later messages may proceed
      }
      this.#o.onError?.(error, message);
      await this.#backOff(message);
      return false;
    } finally {
      stopHeartbeat();
    }
  }

  #heartbeat(message: Message): () => void {
    const period = (this.#o.visibilityTimeoutSeconds * 1000) / 2;
    const timer = setInterval(() => {
      this.#o.client
        .send(
          new ChangeMessageVisibilityCommand({
            QueueUrl: this.#o.queueUrl,
            ReceiptHandle: message.ReceiptHandle,
            VisibilityTimeout: this.#o.visibilityTimeoutSeconds,
          }),
        )
        .catch((error) => this.#o.onError?.(error, message));
    }, period);
    return () => clearInterval(timer);
  }

  async #delete(message: Message): Promise<void> {
    await this.#o.client.send(
      new DeleteMessageCommand({
        QueueUrl: this.#o.queueUrl,
        ReceiptHandle: message.ReceiptHandle,
      }),
    );
  }

  async #deadLetter(message: Message, error: unknown): Promise<void> {
    const fifo = this.#o.deadLetterQueueUrl!.endsWith(".fifo");
    await this.#o.client.send(
      new SendMessageCommand({
        QueueUrl: this.#o.deadLetterQueueUrl,
        MessageBody: message.Body ?? "",
        MessageAttributes: {
          "relay-error": { DataType: "String", StringValue: errorMessage(error).slice(0, 1000) },
        },
        ...(fifo
          ? {
              MessageGroupId: message.Attributes?.MessageGroupId ?? "dead",
              MessageDeduplicationId: message.MessageId,
            }
          : {}),
      }),
    );
    await this.#delete(message);
  }

  async #backOff(message: Message): Promise<void> {
    const receives = Number(message.Attributes?.ApproximateReceiveCount ?? 1);
    const seconds = Math.min(
      this.#o.retryMaxSeconds,
      this.#o.retryBaseSeconds * 2 ** (receives - 1),
    );
    await this.#setVisibility(message, Math.floor(seconds));
  }

  async #setVisibility(message: Message, seconds: number): Promise<void> {
    await this.#o.client
      .send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: this.#o.queueUrl,
          ReceiptHandle: message.ReceiptHandle,
          VisibilityTimeout: seconds,
        }),
      )
      .catch((error) => this.#o.onError?.(error, message));
  }

  async #run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      try {
        await this.poll(signal);
      } catch (error) {
        if (signal.aborted) break;
        this.#o.onError?.(error);
        await sleep(2_000, signal);
      }
    }
  }
}
