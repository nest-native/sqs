import { SqsReceivedMessage } from './driver';
import { SqsBatchContext } from './sqs-batch-context';
import { SqsContext } from './sqs-context';
import { SqsDelivery, SqsDeliveryOptions } from './sqs-delivery';
import { SqsHandlerRun } from './sqs-handler-run';
import { parseSqsBody } from './sqs-message-codec';
import { SqsPermits } from './sqs-permits';
import { SqsRunningWork } from './sqs-running-work';

/**
 * What a handler runner receives: the parsed body and the message's context,
 * or, for a batch handler, the parsed bodies and the batch's context.
 *
 * @internal
 */
export interface SqsHandlerInvocation<Context = SqsContext | SqsBatchContext> {
  payload: unknown;
  context: Context;
}

/** @internal */
export interface SqsDispatcherOptions<Context> extends SqsDeliveryOptions {
  run(invocation: SqsHandlerInvocation<Context>): Promise<unknown>;
  permits: SqsPermits;
  /** The handler's deadline; unset, there is none. */
  handlerTimeoutMs?: number;
  /** Handlers the transport stopped waiting for that are still running. */
  abandoned: Set<SqsHandlerRun>;
}

/** Runs the messages of one consumer and settles them. @internal */
export interface SqsMessageDispatcher {
  /** How many messages are held, from receive to settle. */
  readonly held: number;
  /** How many of them are being handled. */
  readonly inFlight: number;
  /** Take the messages of one receive, whose permits the poller took. */
  dispatch(messages: SqsReceivedMessage[]): void;
  /** Release the held messages whose handler has not started. */
  releaseWaiting(): Promise<void>;
  /** Wait for the messages being handled, then release what is left. */
  drain(timeoutMs: number): Promise<void>;
}

interface Held {
  readonly delivery: SqsDelivery;
  readonly run: SqsHandlerRun;
}

/**
 * Runs each received message through its handler and settles it.
 *
 * A message is deleted only after its handler returned (or the error mapper
 * chose `'delete'`, or the handler called `ctx.delete()`). A `'retry'` sets the
 * message's visibility to the backoff for its receive count — never below one
 * second — so a failing message is not redelivered in a tight loop.
 *
 * On a FIFO queue, the messages of one group run one at a time, in receive
 * order, each after its predecessor settled; different groups run
 * concurrently. The messages waiting behind a running one stay held, each with
 * its permit and its heartbeat. A `'retry'` holds the group: once the failed
 * message's new visibility is set, the group's later held messages are
 * released (visibility 0), so SQS redelivers the failed message first. A
 * delete SQS refuses does the same, since the message is still in the queue.
 *
 * @internal
 */
export class SqsDispatcher implements SqsMessageDispatcher {
  private heldCount = 0;
  private readonly running: SqsRunningWork;
  /** FIFO queues only: each group's held messages in receive order; the first one runs. */
  private readonly chains = new Map<string, Held[]>();

  constructor(private readonly options: SqsDispatcherOptions<SqsContext>) {
    this.running = new SqsRunningWork({ ...options, queueKey: options.queue.key });
  }

  get held(): number {
    return this.heldCount;
  }

  get inFlight(): number {
    return this.running.messages;
  }

  /**
   * Each message owns one permit, given back once it is settled. On a FIFO
   * queue it runs once every earlier held message of its group has settled.
   */
  dispatch(messages: SqsReceivedMessage[]): void {
    for (const message of messages) {
      this.hold(message);
    }
  }

  /**
   * Release every held message whose handler has not started — on a FIFO
   * queue, the messages waiting behind a running one of their group — with
   * visibility 0, so another consumer can take them at once. The first step of
   * the shutdown drain.
   */
  async releaseWaiting(): Promise<void> {
    const waiting = [...this.chains.values()].flatMap(chain => chain.splice(1));
    if (waiting.length === 0) {
      return;
    }
    this.options.logger.log(
      `Releasing ${waiting.length} message(s) on "${this.options.queue.key}" that were waiting behind an ` +
        'earlier message of their group.',
    );
    await this.release(waiting);
  }

  drain(timeoutMs: number): Promise<void> {
    return this.running.drain(timeoutMs);
  }

  private hold(message: SqsReceivedMessage): void {
    const { clock, handlerTimeoutMs, abandoned } = this.options;
    const run = new SqsHandlerRun({ clock, timeoutMs: handlerTimeoutMs, abandoned });
    const delivery: SqsDelivery = new SqsDelivery(this.options, message, run.signal, () =>
      this.releaseSuccessors(delivery),
    );
    const held: Held = { delivery, run };
    this.heldCount += 1;
    if (delivery.group === undefined) {
      this.start(held);
      return;
    }
    const chain = this.chains.get(delivery.group);
    if (chain) {
      chain.push(held);
      return;
    }
    this.chains.set(delivery.group, [held]);
    this.start(held);
  }

  private start(held: Held): void {
    const work = { run: held.run, deliveries: [held.delivery] };
    this.running.track(work, this.process(held), () => this.complete(held.delivery));
  }

  /** A running message settled: give its permit back and run the next of its group. */
  private complete({ group }: SqsDelivery): void {
    this.letGo();
    if (group === undefined) {
      return;
    }
    const chain = this.chains.get(group) as Held[];
    chain.shift();
    const next = chain[0];
    if (next) {
      this.start(next);
    } else {
      this.chains.delete(group);
    }
  }

  private async process({ delivery, run }: Held): Promise<void> {
    const { context } = delivery;
    const result = await run.execute(async () =>
      this.options.run({ payload: parseSqsBody(context.getMessage().Body), context }),
    );
    if (result.status === 'released') {
      return;
    }
    const outcome = result.status === 'failed' ? await delivery.decide(result.error) : 'delete';
    if (!delivery.open) {
      return;
    }
    if (outcome === 'retry') {
      await delivery.retry();
      await this.releaseSuccessors(delivery);
    } else if (!(await delivery.delete())) {
      // SQS still has the message and will deliver it again: nothing of its group may run first.
      await this.releaseSuccessors(delivery);
    }
  }

  /**
   * FIFO queues only: release the messages held behind a retried one in its
   * group, or behind one whose delete SQS refused, so none of them runs before
   * SQS redelivers it. Called once the message's visibility is set or its
   * delete answered: SQS then holds the group until that message is visible
   * again, and serves it first.
   */
  private async releaseSuccessors({ group }: SqsDelivery): Promise<void> {
    if (group === undefined) {
      return;
    }
    // The chain exists while its first message runs; the retried message is that one.
    await this.release((this.chains.get(group) as Held[]).splice(1));
  }

  /** Release held messages that never ran (visibility 0) and give their permits back. */
  private async release(waiting: Held[]): Promise<void> {
    await Promise.all(
      waiting.map(async ({ delivery }) => {
        await delivery.release();
        this.letGo();
      }),
    );
  }

  private letGo(): void {
    this.heldCount -= 1;
    this.options.permits.give(1);
  }
}
