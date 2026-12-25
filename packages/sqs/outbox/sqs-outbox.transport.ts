import { createHash } from 'node:crypto';
import { Inject, Injectable, Type } from '@nestjs/common';
import { NonRetryableMessageError, OutboxEnvelope, OutboxMessage, OutboxTransport } from '@nestjs/outbox';
import { SqsAttributeInput } from '../sqs-message-codec';
import { isSqsIdentifier, SqsMessageValidationError } from '../sqs-message-validation';
import { SqsProducerService, SqsSendError } from '../sqs-producer.service';

/** Options for {@link SqsOutboxTransport}. */
export interface SqsOutboxTransportOptions {
  /**
   * The logical queue a message goes to: a key of `SqsModule`'s `queues`, or a
   * queue name.
   *
   * @default the message's topic
   */
  queue?: string | ((message: OutboxMessage) => string);

  /**
   * Message attributes to send next to the body, at most 10. The outbox
   * headers always travel in the body, which has no such limit.
   */
  attributes?: (message: OutboxMessage) => Record<string, SqsAttributeInput>;

  /**
   * On a standard queue, send the message's key as `MessageGroupId`, which opts
   * it into SQS fair queues. A FIFO queue always gets a group.
   *
   * @default false
   */
  fairQueues?: boolean;
}

/** What SQS answers when the message itself is at fault, so no retry can succeed. */
const PERMANENT_ERRORS = new Set([
  'InvalidMessageContents',
  'InvalidParameterValue',
  'InvalidAttributeName',
  'InvalidAttributeValue',
  'MessageTooLong',
  'BatchRequestTooLong',
]);

/**
 * A transport for `@nestjs/outbox` that publishes to SQS with
 * `SqsProducerService`. "Published" means SQS stored the message.
 *
 * The body is the `OutboxEnvelope` (`id`, `topic`, `key`, `headers`,
 * `createdAt`, `payload`), as the official `ClientProxyTransport` sends it, so a
 * consumer deduplicates by its `id`.
 *
 * On a FIFO queue the message's key is the `MessageGroupId`, which keeps the
 * order the outbox promises per key; a message without a key gets a group of
 * its own. The `MessageDeduplicationId` is the message's id, so SQS drops a
 * publish the relay repeats within 5 minutes.
 *
 * A message SQS can never accept is dead-lettered at once. Every other failure
 * is the relay's to retry.
 *
 * @example
 * ```ts
 * OutboxModule.forRoot({
 *   transports: { sqs: SqsOutboxTransport({ queue: message => message.topic }) },
 * });
 * ```
 *
 * @publicApi
 */
export function SqsOutboxTransport(options: SqsOutboxTransportOptions = {}): Type<OutboxTransport> {
  const { queue = (message: OutboxMessage) => message.topic, attributes, fairQueues = false } = options;

  @Injectable()
  class SqsOutboxTransportHost extends OutboxTransport {
    constructor(@Inject(SqsProducerService) private readonly producer: SqsProducerService) {
      super();
    }

    async publish(message: OutboxMessage, { signal }: { signal: AbortSignal }): Promise<void> {
      const destination = typeof queue === 'function' ? queue(message) : queue;
      const { isFifo } = await this.producer.resolveQueue(destination);
      const outgoing = {
        body: toEnvelope(message),
        attributes: attributes?.(message),
        groupId: groupOf(message, isFifo, fairQueues),
        deduplicationId: isFifo ? toIdentifier(message.id) : undefined,
      };
      try {
        await this.producer.send(destination, outgoing, { signal });
      } catch (error) {
        throw isPermanent(error) ? new NonRetryableMessageError(error.message, { cause: error }) : error;
      }
    }
  }

  return SqsOutboxTransportHost;
}

function toEnvelope({ id, topic, key, headers, createdAt, payload }: OutboxMessage): OutboxEnvelope {
  return { id, topic, key, headers, createdAt, payload };
}

function groupOf(message: OutboxMessage, isFifo: boolean, fairQueues: boolean): string | undefined {
  if (isFifo) {
    return toIdentifier(message.key ?? message.id);
  }
  return fairQueues && message.key !== null ? toIdentifier(message.key) : undefined;
}

/** SQS takes 1 to 128 printable ASCII characters; anything else becomes a hash, always the same one. */
function toIdentifier(value: string): string {
  return isSqsIdentifier(value) ? value : `sha256:${createHash('sha256').update(value).digest('hex')}`;
}

function isPermanent(error: unknown): error is Error {
  if (error instanceof SqsMessageValidationError) {
    return true;
  }
  const code = error instanceof SqsSendError ? error.code : (error as { name?: string } | null)?.name;
  return code !== undefined && PERMANENT_ERRORS.has(code);
}
