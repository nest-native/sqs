import { SqsContext, SqsQueueInfo } from './sqs-context';

/**
 * The transport context of one batch, injected with `@SqsCtx()` into a handler
 * declared with `{ batch: true }`.
 *
 * When the handler returns, every message is deleted except the ones marked
 * with {@link fail}. When it throws, no message is deleted: each one goes to
 * the error mapper.
 *
 * @publicApi
 */
export class SqsBatchContext {
  constructor(
    private readonly queue: SqsQueueInfo,
    /**
     * The context of each message, in the order SQS returned them, which is
     * the order of the payloads `@SqsMessage()` injects.
     */
    readonly messages: readonly SqsContext[],
    /**
     * Aborts when the transport gives up on the batch: at `handlerTimeoutMs`,
     * or at the end of the shutdown drain. Pass it to the I/O your handler does.
     */
    readonly signal: AbortSignal,
    private readonly failures: Map<SqsContext, unknown>,
  ) {}

  /** The queue the messages came from. */
  getQueue(): SqsQueueInfo {
    return this.queue;
  }

  /**
   * Mark one message as failed, by its context (an element of
   * {@link messages}) or its id, before the handler returns. The error mapper
   * then decides about it, with `error`: by default it is retried after its
   * backoff, while the rest of the batch is deleted.
   *
   * On a FIFO queue a retried message holds its group: the later messages of
   * the group are delivered again after it, so process each group in order and
   * skip the rest of a group once one of its messages failed.
   */
  fail(message: SqsContext | string, error: unknown = new Error('The batch handler marked the message as failed')): void {
    const failed = this.messages.filter(context => context === message || context.getMessageId() === message);
    if (failed.length === 0) {
      const id = typeof message === 'string' ? message : message.getMessageId();
      throw new Error(`Message ${id} is not in this batch of "${this.queue.key}".`);
    }
    for (const context of failed) {
      this.failures.set(context, error);
    }
  }
}
