import { LoggerService } from '@nestjs/common';
import { SqsClock } from './clock';
import { SQS_MAX_VISIBILITY_SECONDS } from './constants';
import { SqsReceivedMessage } from './driver';
import { SqsContext, SqsQueueInfo } from './sqs-context';
import { SqsErrorBehavior, SqsErrorMapper } from './sqs-error-mapping';
import { remainingVisibilitySeconds, SqsHeartbeat, SqsHeartbeatBeat } from './sqs-heartbeat';
import { retryDelaySeconds, SqsRetryBackoffOptions } from './sqs-retry-backoff';
import { SqsSettler } from './sqs-settler';

/** What settling a message takes. @internal */
export interface SqsDeliveryOptions {
  queue: SqsQueueInfo;
  errorMapper: SqsErrorMapper;
  retryBackoff?: Required<SqsRetryBackoffOptions>;
  settler: SqsSettler;
  clock: SqsClock;
  logger: LoggerService;
  /** Extends the visibility of every held message; unset when it is off. */
  heartbeat?: SqsHeartbeat;
  random?: () => number;
}

/**
 * One received message, from receive to settle: its context, its heartbeat, and
 * the one decision made about it — deleted, retried or released. The first
 * decision stands; the dispatchers decide which one, and in what order.
 *
 * @internal
 */
export class SqsDelivery {
  readonly context: SqsContext;
  private readonly receiptHandle: string;
  private readonly receivedAt: number;
  /** From receive to settle; unset when the heartbeat is off. */
  private readonly beat?: SqsHeartbeatBeat;
  /** Deleted (by the transport or with `ctx.delete()`), retried or released. */
  private settled = false;
  /** The transport is done with the message: a handler still running cannot touch it. */
  private closed = false;

  constructor(
    private readonly options: SqsDeliveryOptions,
    message: SqsReceivedMessage,
    signal: AbortSignal,
    /** Runs when SQS refuses a `ctx.delete()`, before that call rejects. */
    private readonly onDeleteRefused: () => Promise<void> = async () => undefined,
  ) {
    this.receiptHandle = message.ReceiptHandle as string;
    this.receivedAt = options.clock.now();
    this.beat = options.heartbeat?.start({
      messageId: message.MessageId ?? '',
      receiptHandle: this.receiptHandle,
      receivedAt: this.receivedAt,
    });
    this.context = new SqsContext(options.queue, message, signal, {
      delete: () => this.deleteNow(),
      changeVisibility: seconds => this.changeVisibility(seconds),
    });
  }

  /** Whether nothing was decided about the message yet. */
  get open(): boolean {
    return !this.settled;
  }

  /** The message group, on a FIFO queue only. */
  get group(): string | undefined {
    return this.options.queue.isFifo ? (this.context.getGroupId() ?? '') : undefined;
  }

  /** Ask the error mapper what to do about a failure. Never rejects. */
  async decide(error: unknown): Promise<SqsErrorBehavior> {
    const { errorMapper, logger, queue } = this.options;
    let behavior: SqsErrorBehavior;
    try {
      behavior = (await errorMapper(error, this.context)) === 'delete' ? 'delete' : 'retry';
    } catch (mapperError) {
      logger.error(
        `The SQS error mapper threw while mapping a failure on "${queue.key}" ` +
          `(${describe(mapperError)}); retrying the message.`,
      );
      behavior = 'retry';
    }
    logger.warn(
      `Message ${this.context.getMessageId()} on "${queue.key}" failed: ${describe(error)}; ` +
        `${behavior === 'delete' ? 'deleting it' : 'retrying it'}.`,
    );
    return behavior;
  }

  /** Delete the message. Resolves `false` when SQS refused: it will deliver it again. */
  async delete(): Promise<boolean> {
    this.close();
    await this.beat?.stop();
    return this.options.settler.delete(this.receiptHandle);
  }

  /** Set the backoff as the message's visibility; without a backoff, leave it alone. */
  async retry(): Promise<void> {
    this.close();
    await this.beat?.stop();
    const { retryBackoff, clock, random, settler } = this.options;
    if (!retryBackoff) {
      return;
    }
    const remaining = remainingVisibilitySeconds(clock, this.receivedAt);
    if (remaining < 1) {
      return;
    }
    const delay = retryDelaySeconds(retryBackoff, this.context.getReceiveCount(), random);
    await settler.changeVisibility(this.receiptHandle, Math.min(delay, remaining));
  }

  /** Make the message visible at once, for another consumer. */
  async release(): Promise<void> {
    this.close();
    await this.setVisibility(0);
  }

  private close(): void {
    this.settled = true;
    this.closed = true;
  }

  /** Stop the message's heartbeat, then set its visibility. */
  private async setVisibility(seconds: number): Promise<boolean> {
    await this.beat?.stop();
    return this.options.settler.changeVisibility(this.receiptHandle, seconds);
  }

  /** `ctx.delete()`. */
  private async deleteNow(): Promise<void> {
    if (this.settled) {
      return;
    }
    this.settled = true;
    await this.beat?.stop();
    if (!(await this.options.settler.delete(this.receiptHandle))) {
      await this.onDeleteRefused();
      throw new Error(`SQS did not delete message ${this.context.getMessageId()}.`);
    }
  }

  /** `ctx.changeVisibility()`. */
  private async changeVisibility(seconds: number): Promise<void> {
    if (!Number.isInteger(seconds) || seconds < 0 || seconds > SQS_MAX_VISIBILITY_SECONDS) {
      throw new RangeError(`A visibility timeout is an integer from 0 to ${SQS_MAX_VISIBILITY_SECONDS} seconds.`);
    }
    if (this.closed) {
      return;
    }
    if (!(await this.setVisibility(seconds))) {
      throw new Error(`SQS did not change the visibility of message ${this.context.getMessageId()}.`);
    }
  }
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
