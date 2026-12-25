import { Injectable } from '@nestjs/common';
import { SqsConsumer, type SqsContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import type { Order } from '../common/enhancers';
import { MessageLog } from '../common/message-log.service';

/**
 * A FIFO queue: one customer's notifications go out in order, and different
 * customers' side by side. A failure is retried with a backoff and holds back
 * only that customer.
 */
@Injectable()
@SqsConsumer('notifications')
export class NotificationsConsumer {
  /** Orders whose next notification fails, once each. */
  readonly failOnce = new Set<string>();

  constructor(private readonly log: MessageLog) {}

  @SqsHandler()
  async notify(@SqsMessage() order: Order, @SqsCtx() context: SqsContext): Promise<void> {
    if (this.failOnce.delete(order.id)) {
      throw new Error('The mail server is busy');
    }
    this.log.add(`notified ${order.customerId} of ${order.id}, attempt ${context.getReceiveCount()}`);
  }
}
