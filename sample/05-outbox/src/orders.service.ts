import { Injectable } from '@nestjs/common';
import { Outbox } from '@nestjs/outbox';
import { SampleOutboxStore } from './sample-outbox.store';

export interface OrderPlaced {
  orderId: string;
  customerId: string;
  total: number;
}

/**
 * The producing side. The order and its message are written in one transaction,
 * so the message exists if and only if the order does. The relay publishes it
 * once the transaction has committed.
 */
@Injectable()
export class OrdersService {
  /** Stands in for the orders table. */
  readonly orders = new Map<string, OrderPlaced>();

  constructor(
    private readonly db: SampleOutboxStore,
    private readonly outbox: Outbox,
  ) {}

  /** `check` runs inside the transaction: throwing from it rolls everything back. */
  async place(order: OrderPlaced, check: () => void = () => {}): Promise<string> {
    const message = await this.db.transaction(async tx => {
      const added = await this.outbox.add(tx, {
        topic: 'orders',
        // The ordering key. On a FIFO queue it is the message group, so one
        // customer's orders are published and consumed in order.
        key: order.customerId,
        payload: order,
      });
      check();
      this.orders.set(order.orderId, order);
      return added;
    });
    this.outbox.notify(); // committed: publish now, not at the relay's next poll
    return message.id;
  }
}
