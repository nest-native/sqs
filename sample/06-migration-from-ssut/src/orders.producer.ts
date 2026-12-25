import { Injectable } from '@nestjs/common';
import { SqsProducerService } from '@nest-native/sqs';
import type { Order } from './orders.handler';

/** before: `SqsService`, with an `id` on every message and the producer registered. */
@Injectable()
export class OrdersProducer {
  constructor(private readonly sqs: SqsProducerService) {}

  async place(order: Order): Promise<void> {
    // before: this.sqs.send('orders', { id: order.id, body: order })
    await this.sqs.send('orders', { body: order });
    await this.sqs.send('audit', { body: order });
  }
}
