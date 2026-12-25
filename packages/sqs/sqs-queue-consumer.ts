import { LoggerService } from '@nestjs/common';
import { SqsClock } from './clock';
import { ResolvedConsumerOptions } from './sqs-consumer-options';
import { SqsBatchDispatcher } from './sqs-batch-dispatcher';
import { SqsDispatcher, SqsHandlerInvocation, SqsMessageDispatcher } from './sqs-dispatcher';
import { SqsErrorMapper } from './sqs-error-mapping';
import { SqsHandlerRun } from './sqs-handler-run';
import { SqsHeartbeat } from './sqs-heartbeat';
import { SqsPermits } from './sqs-permits';
import { SqsPoller } from './sqs-poller';
import { ResolvedSqsQueue } from './sqs-queue-registry';
import { SqsRetryBackoffOptions } from './sqs-retry-backoff';
import { SqsSettler } from './sqs-settler';

/** @internal */
export interface SqsQueueConsumerOptions {
  queue: ResolvedSqsQueue;
  consumer: ResolvedConsumerOptions;
  /** The handler takes the messages of one receive at once. */
  batch: boolean;
  /** Shared by every consumer a handle creates: an abandoned handler outlives a restart. */
  abandoned: Set<SqsHandlerRun>;
  run(invocation: SqsHandlerInvocation): Promise<unknown>;
  errorMapper: SqsErrorMapper;
  retryBackoff?: Required<SqsRetryBackoffOptions>;
  clock: SqsClock;
  logger: LoggerService;
}

/** What one queue's consumer is doing. */
export interface SqsQueueConsumerStatus {
  /** How many messages, or batches for a batch handler, it handles at once. */
  concurrency: number;
  /** Every slot is taken, so it is not receiving. */
  saturated: boolean;
  /** Messages it holds, from receive to settle. */
  held: number;
  /** The held messages whose handler is running; the others wait behind their FIFO group. */
  inFlight: number;
  /** Handlers it stopped waiting for (`handlerTimeoutMs`, or a drain) that are still running. */
  abandoned: number;
  /** When a receive last succeeded, in epoch milliseconds; an empty receive counts. */
  lastReceiveAt?: number;
  consecutiveReceiveFailures: number;
  /** Why the last receive failed; unset once one succeeds. */
  lastReceiveError?: string;
  /** A receive has been in flight for over twice its deadline. */
  stalled: boolean;
}

/**
 * One queue's consumer: a poller that receives, a dispatcher that runs the
 * handler, a heartbeat that keeps held messages invisible, and a settler that
 * deletes or changes visibility — sharing one set of permits, so the consumer
 * never holds more messages than its concurrency.
 *
 * @internal
 */
export class SqsQueueConsumer {
  private readonly settler: SqsSettler;
  private readonly dispatcher: SqsMessageDispatcher;
  private readonly permits: SqsPermits;
  private readonly abandoned: Set<SqsHandlerRun>;
  private readonly poller: SqsPoller;

  constructor(options: SqsQueueConsumerOptions) {
    const { queue, consumer, clock, logger } = options;
    const permits = new SqsPermits(consumer.concurrency);
    this.permits = permits;
    this.abandoned = options.abandoned;
    this.settler = new SqsSettler(queue.driver, queue.url, queue.key, logger);
    const heartbeat =
      consumer.heartbeat &&
      new SqsHeartbeat({ ...consumer.heartbeat, settler: this.settler, clock, logger, queueKey: queue.key });
    const Dispatcher = options.batch ? SqsBatchDispatcher : SqsDispatcher;
    this.dispatcher = new Dispatcher({
      queue: {
        key: queue.key,
        name: queue.name,
        url: queue.url,
        isFifo: queue.isFifo,
        client: queue.client,
      },
      run: options.run,
      errorMapper: options.errorMapper,
      retryBackoff: options.retryBackoff,
      settler: this.settler,
      permits,
      clock,
      logger,
      heartbeat,
      handlerTimeoutMs: consumer.handlerTimeoutMs,
      abandoned: options.abandoned,
    });
    this.poller = new SqsPoller({
      queue,
      maxMessages: consumer.maxMessages,
      waitTimeSeconds: consumer.waitTimeSeconds,
      receiveTimeoutMs: consumer.receiveTimeoutMs,
      visibilityTimeout: consumer.visibilityTimeout,
      batch: options.batch,
      permits,
      clock,
      logger,
      dispatch: messages => this.dispatcher.dispatch(messages),
      release: messages => {
        for (const message of messages) {
          void this.settler.changeVisibility(message.ReceiptHandle as string, 0);
        }
      },
    });
  }

  start(): void {
    this.poller.start();
  }

  status(): SqsQueueConsumerStatus {
    return {
      concurrency: this.permits.total,
      saturated: this.permits.available === 0 && this.dispatcher.held > 0,
      held: this.dispatcher.held,
      inFlight: this.dispatcher.inFlight,
      abandoned: this.abandoned.size,
      ...this.poller.status(),
    };
  }

  /**
   * Stop receiving, release the held messages that have not started (FIFO
   * messages waiting behind an earlier one of their group), drain what is
   * running (releasing whatever outlasts `drainTimeoutMs`), then send every
   * pending delete and visibility change.
   */
  async stop(options: { drainTimeoutMs: number; abortReceive: boolean }): Promise<void> {
    await this.poller.stop(options.abortReceive);
    await this.dispatcher.releaseWaiting();
    await this.dispatcher.drain(options.drainTimeoutMs);
    await this.settler.flush();
  }
}
