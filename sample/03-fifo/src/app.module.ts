import { Module } from '@nestjs/common';
import type { SqsModuleOptions } from '@nest-native/sqs';
import { LedgerConsumer } from './ledger.consumer';
import { LedgerService } from './ledger.service';
import type { QueueDefinition } from './local-sqs';

/** A FIFO queue's name ends in `.fifo`, and so does its dead-letter queue's. */
export const queueDefinitions: QueueDefinition[] = [
  { name: 'sample-03-ledger-dlq.fifo', attributes: { FifoQueue: 'true' } },
  {
    name: 'sample-03-ledger.fifo',
    attributes: { FifoQueue: 'true' },
    deadLetter: { queue: 'sample-03-ledger-dlq.fifo', maxReceiveCount: 3 },
  },
];

export const sqsOptions = {
  queues: { ledger: 'sample-03-ledger.fifo' },
  retryBackoff: { initialDelaySeconds: 1, jitter: 'none' },
} satisfies SqsModuleOptions;

@Module({ providers: [LedgerService, LedgerConsumer] })
export class AppModule {}
