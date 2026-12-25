import { Injectable, UseFilters, UseGuards } from '@nestjs/common';
import {
  type SqsContext,
  SqsCtx,
  SqsHandler,
  SqsMessage,
  SqsProducerService,
} from '@nest-native/sqs';
import { DeadLetterFilter, type Order, OrderPipe, SourceGuard } from '../common/enhancers';
import { OrderAudit } from './order-audit.service';

/**
 * Consumes an order and passes it on: to a FIFO queue, in order per customer,
 * and to the analytics queue, which is consumed in batches.
 */
@Injectable()
export class OrdersConsumer {
  constructor(
    private readonly producer: SqsProducerService,
    private readonly audit: OrderAudit,
  ) {}

  @SqsHandler('orders', { handlerTimeoutMs: 30_000 })
  @UseGuards(SourceGuard)
  @UseFilters(DeadLetterFilter)
  async placed(@SqsMessage(OrderPipe) order: Order, @SqsCtx() context: SqsContext): Promise<void> {
    this.audit.step(`receive ${context.getReceiveCount()}`);
    // `signal` aborts at the handler timeout, and at the end of the shutdown drain.
    const { signal } = context;
    await this.producer.send(
      'notifications',
      // The order id deduplicates a second send, should this handler be retried.
      { body: order, groupId: order.customerId, deduplicationId: order.id },
      { signal },
    );
    this.audit.step('notify');
    await this.producer.send('analytics', { body: order }, { signal });
    this.audit.step('analyse');
    this.audit.close(order.id);
  }
}
