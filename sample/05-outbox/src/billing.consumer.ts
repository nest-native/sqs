import { Injectable, Logger } from '@nestjs/common';
import { type SqsContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import { type OutboxEnvelope, OutboxInbox } from '@nestjs/outbox';
import type { OrderPlaced } from './orders.service';

/** What billing charged. */
@Injectable()
export class BillingLedger {
  readonly charges: OrderPlaced[] = [];
}

/**
 * The consuming side. The body is the outbox's envelope. SQS delivers at least
 * once, so the charge goes through `OutboxInbox`, which runs it once per envelope
 * id. With side effects in the same database, `processInTransaction()` makes the
 * charge and the record of it one commit.
 */
@Injectable()
export class BillingConsumer {
  private readonly logger = new Logger(BillingConsumer.name);

  constructor(
    private readonly inbox: OutboxInbox,
    private readonly ledger: BillingLedger,
  ) {}

  @SqsHandler('orders', { concurrency: 4 })
  async charge(
    @SqsMessage() { id, payload }: OutboxEnvelope<OrderPlaced>,
    @SqsCtx() context: SqsContext,
  ): Promise<void> {
    const { duplicate } = await this.inbox.process(
      'billing',
      id,
      () => {
        this.ledger.charges.push(payload);
      },
      { signal: context.signal },
    );
    this.logger.log(`${duplicate ? 'Skipped a redelivery of' : 'Charged'} ${payload.orderId}`);
  }
}
