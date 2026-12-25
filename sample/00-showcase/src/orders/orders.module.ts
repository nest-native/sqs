import { Module } from '@nestjs/common';
import { DeadLetterFilter, OrderPipe, SourceGuard } from '../common/enhancers';
import { OrderAudit } from './order-audit.service';
import { OrdersConsumer } from './orders.consumer';
import { OrdersService } from './orders.service';

/**
 * A consumer is a provider like any other, found wherever it is registered. This
 * one injects providers of its own module, so it is listed next to them.
 */
@Module({
  providers: [OrdersConsumer, OrdersService, OrderAudit, SourceGuard, OrderPipe, DeadLetterFilter],
  exports: [OrdersService],
})
export class OrdersModule {}
