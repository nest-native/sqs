import { Injectable } from '@nestjs/common';
import { SqsConsumerRegistry, SqsHealthIndicator } from '@nest-native/sqs';

/** What an admin endpoint and a readiness probe would call. */
@Injectable()
export class OperationsService {
  constructor(
    private readonly consumers: SqsConsumerRegistry,
    private readonly sqs: SqsHealthIndicator,
  ) {}

  /**
   * Every consumed queue, and the dead-letter queue, which is only sent to. The
   * result is the shape `@nestjs/terminus` expects from an indicator.
   */
  health() {
    return this.sqs.isHealthy('sqs', { queues: ['orders-dlq'] });
  }

  /** Stop one consumer while something it needs is down. In-flight work drains. */
  pause(queue: string): Promise<void> {
    return this.consumers.get(queue).stop();
  }

  resume(queue: string): Promise<void> {
    return this.consumers.get(queue).start();
  }
}
