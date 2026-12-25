import { Injectable } from '@nestjs/common';
import { SqsShutdownOptions } from './interfaces';
import { SqsQueueInfo } from './sqs-context';
import { SqsQueueConsumer, SqsQueueConsumerStatus } from './sqs-queue-consumer';

/** What a consumer is doing now. */
export interface SqsConsumerStatus extends SqsQueueConsumerStatus {
  state: 'running' | 'stopping' | 'stopped';
}

/** @internal */
export interface SqsConsumerDefinition {
  queue: SqsQueueInfo;
  /** `Class.method`. */
  handler: string;
  create(): SqsQueueConsumer;
  shutdown: Required<SqsShutdownOptions>;
}

/**
 * The consumer of one `@SqsHandler`, to stop, start and inspect it from code.
 *
 * @publicApi
 */
export class SqsConsumerHandle {
  /** The queue it consumes. */
  readonly queue: SqsQueueInfo;
  /** The handler, as `Class.method`. */
  readonly handler: string;
  private consumer: SqsQueueConsumer;
  private running = false;
  private stopping?: Promise<void>;
  private closed = false;

  /** @internal */
  constructor(private readonly definition: SqsConsumerDefinition) {
    this.queue = definition.queue;
    this.handler = definition.handler;
    this.consumer = definition.create();
  }

  /**
   * Start receiving. A consumer starts by itself with the application; call
   * this after {@link stop}. It waits for a stop under way, does nothing when
   * the consumer is running, and rejects once the application is shutting down.
   */
  async start(): Promise<void> {
    await this.stopping;
    if (this.closed) {
      throw new Error(`The consumer of "${this.queue.key}" cannot start: the application is shutting down.`);
    }
    if (this.running) {
      return;
    }
    this.running = true;
    this.consumer = this.definition.create();
    this.consumer.start();
  }

  /**
   * Stop as the application's shutdown does: stop receiving, wait for the
   * handlers in flight for at most `drainTimeoutMs`, release what is left, and
   * send every pending delete. The options default to the module's `shutdown`.
   *
   * Do not await it inside a handler of this consumer: it waits for that
   * handler.
   */
  stop(options: SqsShutdownOptions = {}): Promise<void> {
    if (!this.running) {
      return Promise.resolve();
    }
    this.stopping ??= this.consumer.stop({ ...this.definition.shutdown, ...options }).then(() => {
      this.running = false;
      this.stopping = undefined;
    });
    return this.stopping;
  }

  /** What the consumer is doing now. */
  status(): SqsConsumerStatus {
    const running = this.stopping ? 'stopping' : 'running';
    return { state: this.running ? running : 'stopped', ...this.consumer.status() };
  }

  /** Stop for good. @internal */
  shutdown(): Promise<void> {
    this.closed = true;
    return this.stop();
  }
}

/**
 * The application's consumers, one per `@SqsHandler`: pause one while a
 * dependency is down, or read what each is doing. They exist once the
 * application has bootstrapped.
 *
 * @example
 * ```ts
 * await this.consumers.get('orders').stop();
 * ```
 *
 * @publicApi
 */
@Injectable()
export class SqsConsumerRegistry {
  private readonly consumers = new Map<string, SqsConsumerHandle>();

  /** The consumer of a logical queue key. Throws when no handler consumes it. */
  get(queue: string): SqsConsumerHandle {
    const consumer = this.consumers.get(queue);
    if (!consumer) {
      const known = [...this.consumers.keys()].map(key => `"${key}"`).join(', ') || 'none';
      throw new Error(`No @SqsHandler consumes "${queue}" (consumed queues: ${known}).`);
    }
    return consumer;
  }

  getAll(): SqsConsumerHandle[] {
    return [...this.consumers.values()];
  }

  async startAll(): Promise<void> {
    await Promise.all(this.getAll().map(consumer => consumer.start()));
  }

  async stopAll(options?: SqsShutdownOptions): Promise<void> {
    await Promise.all(this.getAll().map(consumer => consumer.stop(options)));
  }

  /** @internal */
  add(definition: SqsConsumerDefinition): void {
    this.consumers.set(definition.queue.key, new SqsConsumerHandle(definition));
  }

  /** @internal */
  async shutdown(): Promise<void> {
    await Promise.all(this.getAll().map(consumer => consumer.shutdown()));
  }
}
