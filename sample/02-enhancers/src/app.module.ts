import { ForbiddenException, Module } from '@nestjs/common';
import type { SqsErrorMapper, SqsModuleOptions } from '@nest-native/sqs';
import { DeadLetterFilter, DurationInterceptor, PaymentPipe, TenantGuard } from './enhancers';
import type { QueueDefinition } from './local-sqs';
import { DuplicatePaymentError } from './payment';
import { PaymentsConsumer } from './payments.consumer';

export const queueDefinitions: QueueDefinition[] = [
  { name: 'sample-02-payments-dlq' },
  {
    name: 'sample-02-payments',
    deadLetter: { queue: 'sample-02-payments-dlq', maxReceiveCount: 3 },
  },
];

/**
 * What happens to an error no filter handled. Deleting is for the errors a
 * second attempt cannot change; everything else is retried after a backoff.
 */
const errorMapper: SqsErrorMapper = error =>
  error instanceof DuplicatePaymentError || error instanceof ForbiddenException ? 'delete' : 'retry';

export const sqsOptions = {
  queues: {
    payments: 'sample-02-payments',
    'payments-dlq': 'sample-02-payments-dlq',
  },
  errorMapper,
  retryBackoff: { initialDelaySeconds: 1, multiplier: 2, maxDelaySeconds: 60, jitter: 'none' },
} satisfies SqsModuleOptions;

@Module({
  providers: [PaymentsConsumer, TenantGuard, DurationInterceptor, PaymentPipe, DeadLetterFilter],
})
export class AppModule {}
