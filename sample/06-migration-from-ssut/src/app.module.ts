import { Logger, Module } from '@nestjs/common';
import type { SqsErrorMapper, SqsModuleOptions } from '@nest-native/sqs';
import type { QueueDefinition } from './local-sqs';
import { OrdersHandler } from './orders.handler';
import { OrdersProducer } from './orders.producer';

export const queueDefinitions: QueueDefinition[] = [
  { name: 'sample-06-orders-dlq' },
  {
    name: 'sample-06-orders',
    deadLetter: { queue: 'sample-06-orders-dlq', maxReceiveCount: 3 },
  },
  { name: 'sample-06-audit', deadLetter: { queue: 'sample-06-orders-dlq', maxReceiveCount: 3 } },
];

/**
 * before: @SqsConsumerEventHandler('orders', 'processing_error')
 *
 * The error mapper sees every error a handler threw, for every queue, and
 * decides what happens to the message.
 */
const errorMapper: SqsErrorMapper = (error, context) => {
  new Logger('SqsErrors').warn(`${context.getQueue().key}: ${error}`);
  return 'retry';
};

/**
 * before: SqsModule.register({ consumers: [...], producers: [...] }), where
 * `orders` appeared once as a consumer and once as a producer. One entry serves
 * both sides now.
 */
export const sqsOptions = {
  queues: {
    orders: {
      name: 'sample-06-orders', // or `url`, as `queueUrl` was
      concurrency: 5, // was `batchSize: 5`
      waitTimeSeconds: 20,
      visibilityTimeout: 60,
      handlerTimeoutMs: 30_000, // was `handleMessageTimeout`
    },
    audit: { name: 'sample-06-audit', maxMessages: 10 },
  },
  errorMapper,
  retryBackoff: { initialDelaySeconds: 1, jitter: 'none' }, // was `terminateVisibilityTimeout`
} satisfies SqsModuleOptions;

@Module({ providers: [OrdersHandler, OrdersProducer] })
export class AppModule {}
