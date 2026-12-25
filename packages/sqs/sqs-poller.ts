import { randomUUID } from 'node:crypto';
import { LoggerService } from '@nestjs/common';
import { sleep, SqsClock } from './clock';
import { SqsReceivedMessage } from './driver';
import { SqsPermits } from './sqs-permits';
import { ResolvedSqsQueue } from './sqs-queue-registry';

/** The first delay after a failed receive; it doubles per failure, up to 30 s. */
const RECEIVE_BACKOFF_INITIAL_MS = 1_000;
const RECEIVE_BACKOFF_MAX_MS = 30_000;

/** @internal */
export interface SqsPollerOptions {
  queue: ResolvedSqsQueue;
  maxMessages: number;
  waitTimeSeconds: number;
  receiveTimeoutMs: number;
  visibilityTimeout?: number;
  /** One permit covers everything a receive returns, for a batch handler. */
  batch: boolean;
  permits: SqsPermits;
  clock: SqsClock;
  logger: LoggerService;
  /** Hand the messages of one receive to the dispatcher; it gives their permits back. */
  dispatch(messages: SqsReceivedMessage[]): void;
  /** Make messages received after stop visible again (visibility 0). */
  release(messages: SqsReceivedMessage[]): void;
}

/** What the receive loop has seen. @internal */
export interface SqsPollerStatus {
  lastReceiveAt?: number;
  consecutiveReceiveFailures: number;
  lastReceiveError?: string;
  stalled: boolean;
}

/**
 * The receive loop of one consumer.
 *
 * It long-polls only when it has free permits, and asks for no more messages
 * than it has permits for. Every receive runs under a deadline, so a request
 * stuck on a half-open connection is aborted and retried instead of stalling
 * the loop: the SDK sets no request timeout of its own. A failed receive backs
 * off (1 s doubling to 30 s) and the loop goes on; it ends only when stopped.
 *
 * @internal
 */
export class SqsPoller {
  private readonly stopping = new AbortController();
  private receiving?: AbortController;
  private loop?: Promise<void>;
  private consecutiveFailures = 0;
  private lastReceiveAt?: number;
  private lastReceiveError?: string;
  /** When the receive in flight started. */
  private receivingSince?: number;

  constructor(private readonly options: SqsPollerOptions) {}

  start(): void {
    this.loop ??= this.run();
  }

  /**
   * Stop receiving. By default the receive in flight is not aborted: stop waits
   * for it to return (it cannot outlast its deadline) and releases whatever it
   * returned, so no message is left invisible until its visibility timeout.
   * `abortReceive` aborts it instead.
   */
  async stop(abortReceive: boolean): Promise<void> {
    this.stopping.abort();
    if (abortReceive) {
      this.receiving?.abort();
    }
    await this.loop;
  }

  status(): SqsPollerStatus {
    const { clock, receiveTimeoutMs } = this.options;
    return {
      lastReceiveAt: this.lastReceiveAt,
      consecutiveReceiveFailures: this.consecutiveFailures,
      lastReceiveError: this.lastReceiveError,
      // The deadline aborts a receive; one still there long after it ignored the abort.
      stalled: this.receivingSince !== undefined && clock.now() - this.receivingSince > 2 * receiveTimeoutMs,
    };
  }

  private async run(): Promise<void> {
    while (await this.options.permits.waitForAvailable(this.stopping.signal)) {
      await this.pollOnce();
    }
  }

  private async pollOnce(): Promise<void> {
    const { permits, batch, maxMessages } = this.options;
    const requested = batch ? maxMessages : Math.min(maxMessages, permits.available);
    const taken = batch ? 1 : requested;
    permits.take(taken);
    this.receivingSince = this.options.clock.now();
    const outcome = await this.receiveWithDeadline(requested);
    this.receivingSince = undefined;
    if ('messages' in outcome) {
      this.accept(outcome.messages, taken);
      return;
    }
    permits.give(taken);
    await this.recover(outcome.failure);
  }

  /** One receive under its deadline. The deadline is cleared before any backoff starts. */
  private async receiveWithDeadline(
    maxMessages: number,
  ): Promise<{ messages: SqsReceivedMessage[] } | { failure: string }> {
    const { clock, receiveTimeoutMs } = this.options;
    const receiving = new AbortController();
    this.receiving = receiving;
    let timedOut = false;
    const deadline = clock.setTimeout(() => {
      timedOut = true;
      receiving.abort();
    }, receiveTimeoutMs);
    let outcome: { messages: SqsReceivedMessage[] } | { failure: string };
    try {
      outcome = { messages: await this.receive(maxMessages, receiving.signal) };
    } catch (error) {
      outcome = { failure: timedOut ? `no response within ${receiveTimeoutMs} ms` : describe(error) };
    }
    clock.clearTimeout(deadline);
    this.receiving = undefined;
    return outcome;
  }

  private receive(maxMessages: number, signal: AbortSignal): Promise<SqsReceivedMessage[]> {
    const { queue } = this.options;
    return queue.driver.receiveMessages(
      {
        queueUrl: queue.url,
        maxMessages,
        waitTimeSeconds: this.options.waitTimeSeconds,
        visibilityTimeout: this.options.visibilityTimeout,
        receiveRequestAttemptId: queue.isFifo ? randomUUID() : undefined,
      },
      { signal },
    );
  }

  private accept(messages: SqsReceivedMessage[], taken: number): void {
    this.consecutiveFailures = 0;
    this.lastReceiveError = undefined;
    this.lastReceiveAt = this.options.clock.now();
    const settleable = messages.filter(message => message.ReceiptHandle);
    if (settleable.length < messages.length) {
      this.options.logger.warn(
        `SQS returned ${messages.length - settleable.length} message(s) without a receipt handle ` +
          `on "${this.options.queue.key}"; they cannot be settled and were skipped.`,
      );
    }
    if (settleable.length === 0) {
      this.options.permits.give(taken);
      return;
    }
    if (this.stopping.signal.aborted) {
      this.options.permits.give(taken);
      this.options.release(settleable);
      return;
    }
    this.options.permits.give(this.options.batch ? 0 : taken - settleable.length);
    this.options.dispatch(settleable);
  }

  private async recover(reason: string): Promise<void> {
    if (this.stopping.signal.aborted) {
      return;
    }
    this.consecutiveFailures += 1;
    this.lastReceiveError = reason;
    const delay = Math.min(
      RECEIVE_BACKOFF_MAX_MS,
      RECEIVE_BACKOFF_INITIAL_MS * 2 ** (this.consecutiveFailures - 1),
    );
    this.options.logger.warn(
      `Receiving from "${this.options.queue.key}" failed (${reason}); retrying in ${delay} ms ` +
        `(failure ${this.consecutiveFailures} in a row).`,
    );
    await sleep(this.options.clock, delay, this.stopping.signal);
  }
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
