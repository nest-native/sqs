import { LoggerService } from '@nestjs/common';
import { settlesWithin, SqsClock } from './clock';
import { SqsDelivery } from './sqs-delivery';
import { SqsHandlerRun } from './sqs-handler-run';

/** One handler run and the messages it is about. @internal */
export interface SqsWork {
  readonly run: SqsHandlerRun;
  readonly deliveries: readonly SqsDelivery[];
}

/** @internal */
export interface SqsRunningWorkOptions {
  queueKey: string;
  clock: SqsClock;
  logger: LoggerService;
}

/**
 * The work of one consumer whose handler started, until its messages are
 * settled: what the shutdown drain waits for, and what it gives up on.
 *
 * @internal
 */
export class SqsRunningWork {
  private readonly work = new Map<SqsWork, Promise<void>>();

  constructor(private readonly options: SqsRunningWorkOptions) {}

  /** How many messages are being handled. */
  get messages(): number {
    return [...this.work.keys()].reduce((total, { deliveries }) => total + deliveries.length, 0);
  }

  /** Track `processing` until it settles, then run `complete`. */
  track(work: SqsWork, processing: Promise<void>, complete: () => void): void {
    this.work.set(
      work,
      processing.finally(() => {
        this.work.delete(work);
        complete();
      }),
    );
  }

  /**
   * Wait up to `timeoutMs` for the messages being handled. Those still running
   * then are given up on: their `signal` aborts and they are released
   * (visibility 0), so another consumer picks them up at once.
   */
  async drain(timeoutMs: number): Promise<void> {
    const { clock, logger, queueKey } = this.options;
    const pending = [...this.work.values()];
    if (pending.length === 0 || (await settlesWithin(clock, Promise.allSettled(pending), timeoutMs))) {
      return;
    }
    // A message whose delete or retry is already under way is finishing, not stuck.
    const stragglers = [...this.work.keys()].flatMap(({ run, deliveries }) =>
      deliveries.filter(delivery => delivery.open).map(delivery => ({ run, delivery })),
    );
    if (stragglers.length === 0) {
      return;
    }
    logger.warn(
      `${stragglers.length} message(s) on "${queueKey}" were still being handled after ` +
        `${timeoutMs} ms; releasing them for another consumer.`,
    );
    await Promise.all(
      stragglers.map(({ run, delivery }) => {
        const released = delivery.release();
        run.release();
        return released;
      }),
    );
  }
}
