import { Module } from '@nestjs/common';
import { InvoicesConsumer } from './invoices.consumer';
import { InvoicesService } from './invoices.service';
import type { QueueDefinition } from './local-sqs';

/** The physical queue behind the logical key `invoices`. */
export const queues = { invoices: 'sample-01-invoices' };
export const queueDefinitions: QueueDefinition[] = [{ name: queues.invoices }];

/** `SqsModule` is global, so the producer is injectable here without importing it. */
@Module({ providers: [InvoicesService, InvoicesConsumer] })
export class AppModule {}
