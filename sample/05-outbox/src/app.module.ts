import { Module } from '@nestjs/common';
import { SqsOutboxTransport } from '@nest-native/sqs/outbox';
import { OutboxModule } from '@nestjs/outbox';
import { BillingConsumer, BillingLedger } from './billing.consumer';
import type { QueueDefinition } from './local-sqs';
import { OrdersService } from './orders.service';
import { SampleOutboxStore } from './sample-outbox.store';

export const queueDefinitions: QueueDefinition[] = [
  { name: 'sample-05-orders-dlq.fifo', attributes: { FifoQueue: 'true' } },
  {
    name: 'sample-05-orders.fifo',
    attributes: { FifoQueue: 'true' },
    deadLetter: { queue: 'sample-05-orders-dlq.fifo', maxReceiveCount: 5 },
  },
];

/** A message's topic, `orders`, is the logical queue it is published to. */
export const sqsOptions = { queues: { orders: 'sample-05-orders.fifo' } };

/** `SqsModule` is global, so the transport gets its `SqsProducerService`. */
@Module({
  imports: [OutboxModule.forRoot({ transports: { sqs: SqsOutboxTransport() } })],
  providers: [SampleOutboxStore, OrdersService, BillingLedger, BillingConsumer],
})
export class AppModule {}
