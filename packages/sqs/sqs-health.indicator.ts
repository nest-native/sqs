import { Inject, Injectable } from '@nestjs/common';
import { settlesWithin, SqsClock, systemClock } from './clock';
import { SqsModuleOptions } from './interfaces';
import { SqsConsumerRegistry, SqsConsumerStatus } from './sqs-consumer-registry';
import { SqsQueueRegistry } from './sqs-queue-registry';
import { SQS_MODULE_OPTIONS } from './tokens';

/** Options for {@link SqsHealthIndicator.isHealthy}. */
export interface SqsHealthCheckOptions {
  /**
   * How long SQS may take to answer for a queue before it counts as
   * unreachable.
   *
   * @default 5000
   */
  timeoutMs?: number;
  /**
   * Logical queues to check besides the consumed ones: the queues the
   * application only sends to.
   */
  queues?: string[];
}

/** One queue's health, with the details that explain it. */
export interface SqsQueueHealth {
  status: 'up' | 'down';
  /** Why it is down. */
  message?: string;
  /** How long SQS took to answer. */
  latencyMs?: number;
  /** `ApproximateNumberOfMessages`: waiting to be received. */
  messages?: number;
  /** `ApproximateNumberOfMessagesNotVisible`: received by some consumer, not settled yet. */
  messagesInFlight?: number;
  /** This application's consumer of the queue. */
  consumer?: SqsConsumerStatus;
}

/** One indicator's status, with the details that explain it. */
export interface SqsHealthStatus {
  status: 'up' | 'down';
  /** Why it is down. */
  message?: string;
  queues: Record<string, SqsQueueHealth>;
  [detail: string]: unknown;
}

/**
 * A check's result, keyed by the name the caller gave it — the
 * `HealthIndicatorResult` shape `@nestjs/terminus` expects, so the indicator
 * plugs into `HealthCheckService.check()` without the package depending on
 * terminus.
 */
export type SqsHealthIndicatorResult = Record<string, SqsHealthStatus>;

/** The default {@link SqsHealthCheckOptions.timeoutMs}. */
export const DEFAULT_SQS_HEALTH_TIMEOUT_MS = 5_000;

/** A single failed receive is retried within seconds; this many in a row is an outage. */
const RECEIVE_FAILURES_DOWN = 3;

/**
 * Whether the application's queues answer and its consumers receive, for
 * readiness probes and `@nestjs/terminus`:
 *
 * ```ts
 * @Get('health')
 * @HealthCheck()
 * check() {
 *   return this.health.check([() => this.sqs.isHealthy('sqs')]);
 * }
 * ```
 *
 * Each queue is asked for its attributes under a timeout: a round trip that
 * proves SQS answers, the queue exists and the credentials work. It needs
 * `sqs:GetQueueAttributes`. A running consumer is `down` as well when its last
 * three receives failed, or when a receive outlived its deadline twice over.
 *
 * A busy consumer is not `down`: `saturated` and `abandoned` are details. Nor
 * is one you stopped. Overlapping checks of a queue share one round trip.
 *
 * @publicApi
 */
@Injectable()
export class SqsHealthIndicator {
  private readonly clock: SqsClock;
  private readonly probes = new Map<string, Promise<SqsQueueHealth>>();

  constructor(
    @Inject(SQS_MODULE_OPTIONS) options: SqsModuleOptions,
    private readonly queues: SqsQueueRegistry,
    private readonly consumers: SqsConsumerRegistry,
  ) {
    this.clock = options.clock ?? systemClock;
  }

  /**
   * Check the consumed queues, and `options.queues`, and report them under
   * `key`. It resolves either way — a `down` result is what fails a terminus
   * check.
   */
  async isHealthy(key = 'sqs', options: SqsHealthCheckOptions = {}): Promise<SqsHealthIndicatorResult> {
    const statuses = new Map(this.consumers.getAll().map(consumer => [consumer.queue.key, consumer.status()]));
    const asked = new Set(options.queues);
    const keys = [...new Set([...statuses.keys(), ...asked])];
    if (keys.length === 0) {
      const message = 'Nothing to check: no @SqsHandler is registered and no queues were given.';
      return { [key]: { status: 'down', message, queues: {} } };
    }
    const timeoutMs = options.timeoutMs ?? DEFAULT_SQS_HEALTH_TIMEOUT_MS;
    const checked = await Promise.all(
      keys.map(async queue => [queue, await this.check(queue, statuses.get(queue), asked.has(queue), timeoutMs)] as const),
    );
    const down = checked.filter(([, health]) => health.status === 'down');
    const queues = Object.fromEntries(checked);
    if (down.length === 0) {
      return { [key]: { status: 'up', queues } };
    }
    const message = down.map(([queue, health]) => `"${queue}": ${health.message}`).join('; ');
    return { [key]: { status: 'down', message, queues } };
  }

  private async check(
    queue: string,
    consumer: SqsConsumerStatus | undefined,
    asked: boolean,
    timeoutMs: number,
  ): Promise<SqsQueueHealth> {
    if (!consumer) {
      return this.probe(queue, timeoutMs);
    }
    // A queue whose consumer you stopped is asked about only when you name it.
    const health: SqsQueueHealth =
      asked || consumer.state === 'running' ? await this.probe(queue, timeoutMs) : { status: 'up' };
    const problem = health.message ?? consumerProblem(consumer);
    return problem === undefined ? { ...health, consumer } : { ...health, status: 'down', message: problem, consumer };
  }

  /** One round trip per queue at a time: a check that overlaps another shares it. */
  private probe(queue: string, timeoutMs: number): Promise<SqsQueueHealth> {
    let probe = this.probes.get(queue);
    if (!probe) {
      probe = this.ask(queue, timeoutMs).finally(() => this.probes.delete(queue));
      this.probes.set(queue, probe);
    }
    return probe;
  }

  private async ask(queue: string, timeoutMs: number): Promise<SqsQueueHealth> {
    const started = this.clock.now();
    const abort = new AbortController();
    const answer = this.queues
      .resolve(queue)
      .then(({ driver, url }) =>
        driver.getQueueAttributes(url, ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'], {
          signal: abort.signal,
        }),
      );
    if (!(await settlesWithin(this.clock, answer, timeoutMs))) {
      abort.abort();
      return { status: 'down', message: `SQS did not answer within ${timeoutMs} ms` };
    }
    try {
      const attributes = await answer;
      return {
        status: 'up',
        latencyMs: this.clock.now() - started,
        messages: Number(attributes.ApproximateNumberOfMessages),
        messagesInFlight: Number(attributes.ApproximateNumberOfMessagesNotVisible),
      };
    } catch (error) {
      return { status: 'down', message: error instanceof Error ? error.message : String(error) };
    }
  }
}

function consumerProblem(consumer: SqsConsumerStatus): string | undefined {
  if (consumer.state !== 'running') {
    return undefined;
  }
  if (consumer.consecutiveReceiveFailures >= RECEIVE_FAILURES_DOWN) {
    return `the last ${consumer.consecutiveReceiveFailures} receives failed (${consumer.lastReceiveError})`;
  }
  return consumer.stalled ? 'a receive is stuck: it outlived its deadline' : undefined;
}
