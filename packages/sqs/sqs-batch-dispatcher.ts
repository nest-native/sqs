import { SqsReceivedMessage } from './driver';
import { SqsBatchContext } from './sqs-batch-context';
import { SqsContext } from './sqs-context';
import { SqsDelivery } from './sqs-delivery';
import { SqsDispatcherOptions, SqsMessageDispatcher } from './sqs-dispatcher';
import { SqsErrorBehavior } from './sqs-error-mapping';
import { SqsHandlerRun } from './sqs-handler-run';
import { parseSqsBody } from './sqs-message-codec';
import { SqsRunningWork } from './sqs-running-work';

/**
 * Runs the messages of one receive through a batch handler, in one call, and
 * settles each of them. A batch owns one permit.
 *
 * A message is deleted when the handler returned without marking it as failed.
 * A marked one, and every message when the handler threw or ran out of time, is
 * mapped by the error mapper on its own.
 *
 * On a FIFO queue, once a message is retried the later messages of its group
 * are released (visibility 0) after its new visibility is set, processed or
 * not: SQS then redelivers the group from the failed message on.
 *
 * @internal
 */
export class SqsBatchDispatcher implements SqsMessageDispatcher {
  private readonly running: SqsRunningWork;

  constructor(private readonly options: SqsDispatcherOptions<SqsBatchContext>) {
    this.running = new SqsRunningWork({ ...options, queueKey: options.queue.key });
  }

  /** A batch starts as soon as it is received, so nothing is held that is not running. */
  get held(): number {
    return this.running.messages;
  }

  get inFlight(): number {
    return this.running.messages;
  }

  dispatch(messages: SqsReceivedMessage[]): void {
    const { clock, handlerTimeoutMs, abandoned, permits } = this.options;
    const run = new SqsHandlerRun({ clock, timeoutMs: handlerTimeoutMs, abandoned });
    const deliveries = messages.map(message => new SqsDelivery(this.options, message, run.signal));
    this.running.track({ run, deliveries }, this.process(run, deliveries), () => permits.give(1));
  }

  async releaseWaiting(): Promise<void> {}

  drain(timeoutMs: number): Promise<void> {
    return this.running.drain(timeoutMs);
  }

  private async process(run: SqsHandlerRun, deliveries: SqsDelivery[]): Promise<void> {
    const contexts = deliveries.map(({ context }) => context);
    const failures = new Map<SqsContext, unknown>();
    const context = new SqsBatchContext(this.options.queue, contexts, run.signal, failures);
    const result = await run.execute(async () =>
      this.options.run({ payload: contexts.map(message => parseSqsBody(message.getMessage().Body)), context }),
    );
    if (result.status === 'released') {
      return;
    }
    if (result.status === 'failed') {
      for (const message of contexts.filter(candidate => !failures.has(candidate))) {
        failures.set(message, result.error);
      }
    }
    const outcomes = await Promise.all(
      deliveries.map(async (delivery): Promise<SqsErrorBehavior> =>
        delivery.open && failures.has(delivery.context) ? delivery.decide(failures.get(delivery.context)) : 'delete',
      ),
    );
    await this.settle(deliveries, outcomes);
  }

  private async settle(deliveries: SqsDelivery[], outcomes: SqsErrorBehavior[]): Promise<void> {
    /** FIFO queues only: the groups a retried message holds. */
    const heldGroups = new Set<string>();
    const successors: SqsDelivery[] = [];
    const settling: Promise<unknown>[] = [];
    deliveries.forEach((delivery, index) => {
      if (!delivery.open) {
        return;
      }
      const { group } = delivery;
      if (group !== undefined && heldGroups.has(group)) {
        successors.push(delivery);
      } else if (outcomes[index] === 'retry') {
        settling.push(delivery.retry());
        if (group !== undefined) {
          heldGroups.add(group);
        }
      } else {
        settling.push(delivery.delete());
      }
    });
    await Promise.all(settling);
    await Promise.all(successors.map(delivery => delivery.release()));
  }
}
