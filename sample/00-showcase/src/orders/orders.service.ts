import { Injectable } from '@nestjs/common';
import { SqsProducerService } from '@nest-native/sqs';
import type { Order } from '../common/enhancers';

/** The entry point of the flow: an order goes to a standard queue. */
@Injectable()
export class OrdersService {
  constructor(private readonly producer: SqsProducerService) {}

  async place(order: Order): Promise<void> {
    await this.producer.send('orders', { body: order, attributes: { source: 'web' } });
  }
}
