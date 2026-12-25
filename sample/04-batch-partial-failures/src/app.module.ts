import { Module } from '@nestjs/common';
import type { SqsModuleOptions } from '@nest-native/sqs';
import type { QueueDefinition } from './local-sqs';
import { ReadingsConsumer } from './readings.consumer';
import { ReadingsStore } from './readings.store';

export const queueDefinitions: QueueDefinition[] = [
  { name: 'sample-04-readings-dlq' },
  {
    name: 'sample-04-readings',
    deadLetter: { queue: 'sample-04-readings-dlq', maxReceiveCount: 5 },
  },
];

export const sqsOptions = {
  queues: { readings: 'sample-04-readings' },
  retryBackoff: { initialDelaySeconds: 1, jitter: 'none' },
} satisfies SqsModuleOptions;

@Module({ providers: [ReadingsStore, ReadingsConsumer] })
export class AppModule {}
