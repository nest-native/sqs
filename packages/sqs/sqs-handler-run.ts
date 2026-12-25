import { SqsClock } from './clock';

/**
 * A handler ran longer than the consumer's `handlerTimeoutMs`. The error mapper
 * receives it, and it is the `reason` of the context's `signal`.
 *
 * @publicApi
 */
export class SqsHandlerTimeoutError extends Error {
  override readonly name = 'SqsHandlerTimeoutError';

  constructor(readonly timeoutMs: number) {
    super(`The handler did not finish within ${timeoutMs} ms`);
  }
}

/**
 * How a handler run ended, for the dispatcher: `released` means the shutdown
 * drain gave up on it and already released its messages.
 *
 * @internal
 */
export type SqsRunResult = { status: 'returned' } | { status: 'failed'; error: unknown } | { status: 'released' };

/** @internal */
export interface SqsHandlerRunOptions {
  clock: SqsClock;
  /** Unset, the handler may run for as long as it likes. */
  timeoutMs?: number;
  /**
   * The runs of this consumer the transport stopped waiting for and whose
   * handler has not finished: nothing can stop a running promise.
   */
  abandoned: Set<SqsHandlerRun>;
}

/**
 * One run of a handler, for one message or one batch: its abort signal, its
 * deadline, and what happens when the transport stops waiting for it. The
 * result is settled once; whatever an abandoned handler does later changes
 * nothing.
 *
 * @internal
 */
export class SqsHandlerRun {
  private readonly controller = new AbortController();
  private readonly result: Promise<SqsRunResult>;
  private settle!: (result: SqsRunResult) => void;
  private finished = false;

  constructor(private readonly options: SqsHandlerRunOptions) {
    this.result = new Promise(resolve => {
      this.settle = resolve;
    });
  }

  get signal(): AbortSignal {
    return this.controller.signal;
  }

  async execute(handler: () => Promise<unknown>): Promise<SqsRunResult> {
    const { clock, timeoutMs } = this.options;
    const deadline =
      timeoutMs === undefined ? undefined : clock.setTimeout(() => this.expire(timeoutMs), timeoutMs);
    void this.finish(handler);
    const result = await this.result;
    if (deadline !== undefined) {
      clock.clearTimeout(deadline);
    }
    return result;
  }

  /** Stop waiting for the handler, whose messages the shutdown drain released. */
  release(): void {
    this.abandon({ status: 'released' });
  }

  private expire(timeoutMs: number): void {
    const error = new SqsHandlerTimeoutError(timeoutMs);
    this.abandon({ status: 'failed', error }, error);
  }

  private abandon(result: SqsRunResult, reason?: Error): void {
    if (this.finished) {
      return;
    }
    this.options.abandoned.add(this);
    this.settle(result);
    this.controller.abort(reason);
  }

  private async finish(handler: () => Promise<unknown>): Promise<void> {
    let result: SqsRunResult;
    try {
      await handler();
      result = { status: 'returned' };
    } catch (error) {
      result = { status: 'failed', error };
    }
    this.finished = true;
    this.options.abandoned.delete(this);
    this.settle(result);
  }
}
