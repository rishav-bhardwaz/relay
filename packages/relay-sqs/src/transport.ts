import {
  type MessageAttributeValue,
  SendMessageBatchCommand,
  type SendMessageBatchRequestEntry,
  type SQSClient,
} from "@aws-sdk/client-sqs";
import {
  type Envelope,
  encodeEnvelope,
  errorMessage,
  type SendResult,
  type Transport,
} from "@rishav-bhardwaz/relay-core";

export interface SqsTransportOptions {
  client: SQSClient;
  /** One queue, or pick one per message. */
  queueUrl: string | ((envelope: Envelope) => string);
  name?: string;
  /**
   * FIFO queues only. Defaults to the envelope key (per-key order), or the
   * message id for unkeyed messages so they never queue behind each other.
   */
  messageGroupId?: (envelope: Envelope) => string;
}

const BATCH = 10; // SQS SendMessageBatch limit

/**
 * Sends envelopes as SQS messages, ten per request. On a FIFO queue the
 * envelope key becomes the MessageGroupId, so SQS preserves exactly the order
 * relay preserves, and the envelope id becomes the deduplication id, so a
 * resend within SQS's 5-minute window is dropped by SQS itself.
 */
export class SqsTransport implements Transport {
  readonly name: string;
  readonly #client: SQSClient;
  readonly #queueUrl: (envelope: Envelope) => string;
  readonly #group: (envelope: Envelope) => string;

  constructor(options: SqsTransportOptions) {
    this.#client = options.client;
    const url = options.queueUrl;
    this.#queueUrl = typeof url === "string" ? () => url : url;
    this.#group = options.messageGroupId ?? ((e) => e.key ?? e.id);
    this.name = options.name ?? "sqs";
  }

  async send(batch: readonly Envelope[]): Promise<SendResult[]> {
    const byQueue = new Map<string, Envelope[]>();
    for (const envelope of batch) {
      const url = this.#queueUrl(envelope);
      byQueue.set(url, [...(byQueue.get(url) ?? []), envelope]);
    }
    const requests: Promise<SendResult[]>[] = [];
    for (const [url, envelopes] of byQueue) {
      for (let i = 0; i < envelopes.length; i += BATCH) {
        requests.push(this.#sendBatch(url, envelopes.slice(i, i + BATCH)));
      }
    }
    return (await Promise.all(requests)).flat();
  }

  async #sendBatch(queueUrl: string, envelopes: Envelope[]): Promise<SendResult[]> {
    const fifo = queueUrl.endsWith(".fifo");
    const entries: SendMessageBatchRequestEntry[] = envelopes.map((envelope) => ({
      Id: envelope.id,
      MessageBody: encodeEnvelope(envelope),
      MessageAttributes: attributes(envelope),
      ...(fifo
        ? { MessageGroupId: this.#group(envelope), MessageDeduplicationId: envelope.id }
        : {}),
    }));
    try {
      const response = await this.#client.send(
        new SendMessageBatchCommand({ QueueUrl: queueUrl, Entries: entries }),
      );
      const failed = new Map((response.Failed ?? []).map((f) => [f.Id, f]));
      return envelopes.map((envelope): SendResult => {
        const failure = failed.get(envelope.id);
        if (!failure) return { id: envelope.id, ok: true };
        // SenderFault: the message itself is unacceptable (too large, bad
        // attribute). Sending it again cannot succeed.
        return {
          id: envelope.id,
          ok: false,
          error: `${failure.Code}: ${failure.Message ?? "send failed"}`,
          permanent: failure.SenderFault === true,
        };
      });
    } catch (error) {
      return envelopes.map((e) => ({ id: e.id, ok: false, error: errorMessage(error) }));
    }
  }
}

function attributes(envelope: Envelope): Record<string, MessageAttributeValue> {
  // Lets SQS subscription filters and humans in the console see the type
  // without parsing the body.
  return { "relay-type": { DataType: "String", StringValue: envelope.type } };
}
