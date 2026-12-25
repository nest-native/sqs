import { Injectable } from '@nestjs/common';
import { type SqsBatchContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import type { Order } from '../common/enhancers';
import { MessageLog } from '../common/message-log.service';

/** Takes a whole receive in one call, and retries only what it could not store. */
@Injectable()
export class AnalyticsConsumer {
  /** Orders the warehouse refuses, for now. */
  readonly refused = new Set<string>();

  constructor(private readonly log: MessageLog) {}

  @SqsHandler('analytics', { batch: true, maxMessages: 10 })
  async store(@SqsMessage() orders: Order[], @SqsCtx() context: SqsBatchContext): Promise<void> {
    const stored = orders.filter((order, index) => {
      if (this.refused.has(order.id)) {
        context.fail(context.messages[index], new Error(`Refused ${order.id}`));
        return false;
      }
      return true;
    });
    if (stored.length > 0) {
      this.log.add(`stored ${stored.map(({ id }) => id).join(', ')}`);
    }
  }
}
