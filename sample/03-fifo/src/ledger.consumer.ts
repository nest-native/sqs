import { Injectable, Logger } from '@nestjs/common';
import { type SqsContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import type { LedgerEntry } from './ledger.service';

/**
 * Up to four accounts at a time, each one in order. A failed entry holds the
 * entries behind it in its own account, and only those, until it succeeds or the
 * redrive policy moves it to the dead-letter queue.
 */
@Injectable()
export class LedgerConsumer {
  readonly applied: string[] = [];
  /** Entry ids whose next attempt fails, once each. */
  readonly failOnce = new Set<string>();
  private readonly logger = new Logger(LedgerConsumer.name);

  @SqsHandler('ledger', { concurrency: 4 })
  async apply(@SqsMessage() entry: LedgerEntry, @SqsCtx() context: SqsContext): Promise<void> {
    if (this.failOnce.delete(entry.id)) {
      throw new Error(`Could not apply ${entry.id} on attempt ${context.getReceiveCount()}`);
    }
    this.applied.push(entry.id);
    this.logger.log(`${entry.accountId}: applied ${entry.id}`);
  }
}
