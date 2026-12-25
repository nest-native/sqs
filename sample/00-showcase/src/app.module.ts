import { Module } from '@nestjs/common';
import { APP_INTERCEPTOR } from '@nestjs/core';
import type { SqsModuleOptions } from '@nest-native/sqs';
import { AnalyticsModule } from './analytics/analytics.module';
import { CommonModule } from './common/common.module';
import { TraceInterceptor } from './common/enhancers';
import type { QueueDefinition } from './local-sqs';
import { NotificationsModule } from './notifications/notifications.module';
import { OperationsService } from './operations/operations.service';
import { OrdersModule } from './orders/orders.module';

const redrive = (queue: string) => ({ queue, maxReceiveCount: 5 });
export const queueDefinitions: QueueDefinition[] = [
  { name: 'showcase-orders-dlq' },
  { name: 'showcase-orders', deadLetter: redrive('showcase-orders-dlq') },
  { name: 'showcase-analytics', deadLetter: redrive('showcase-orders-dlq') },
  { name: 'showcase-notifications-dlq.fifo', attributes: { FifoQueue: 'true' } },
  {
    name: 'showcase-notifications.fifo',
    attributes: { FifoQueue: 'true' },
    deadLetter: redrive('showcase-notifications-dlq.fifo'),
  },
];

/**
 * The code names queues by key; this maps the keys to physical queues and sets
 * how each is consumed. In an application it comes from configuration, through
 * `SqsModule.forRootAsync()`.
 */
export const sqsOptions = {
  queues: {
    orders: { name: 'showcase-orders', concurrency: 5 },
    'orders-dlq': 'showcase-orders-dlq',
    notifications: { name: 'showcase-notifications.fifo', concurrency: 4 },
    analytics: 'showcase-analytics',
  },
  retryBackoff: { initialDelaySeconds: 1, maxDelaySeconds: 60, jitter: 'none' },
} satisfies SqsModuleOptions;

@Module({
  imports: [CommonModule, OrdersModule, NotificationsModule, AnalyticsModule],
  providers: [
    OperationsService,
    TraceInterceptor,
    { provide: APP_INTERCEPTOR, useExisting: TraceInterceptor },
  ],
})
export class AppModule {}
