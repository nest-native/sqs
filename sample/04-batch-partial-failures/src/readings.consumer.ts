import { Injectable, Logger } from '@nestjs/common';
import { type SqsBatchContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import { type Reading, ReadingsStore } from './readings.store';

/**
 * With `batch: true` the handler takes every message of one receive, up to
 * `maxMessages`, in one call: one insert instead of ten.
 *
 * Returning deletes every message except the ones marked with `context.fail()`,
 * which are retried on their own. Throwing deletes none.
 */
@Injectable()
export class ReadingsConsumer {
  private readonly logger = new Logger(ReadingsConsumer.name);

  constructor(private readonly store: ReadingsStore) {}

  @SqsHandler('readings', { batch: true, maxMessages: 10 })
  async save(@SqsMessage() readings: Reading[], @SqsCtx() context: SqsBatchContext): Promise<void> {
    const rejected = await this.store.insertMany(readings);
    for (const { index, reason } of rejected) {
      context.fail(context.messages[index], reason);
    }
    this.logger.log(`Saved ${readings.length - rejected.length} of ${readings.length} readings`);
  }
}
