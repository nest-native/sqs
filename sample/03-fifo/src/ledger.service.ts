import { Injectable } from '@nestjs/common';
import { SqsProducerService, type SqsSendResult } from '@nest-native/sqs';

export interface LedgerEntry {
  id: string;
  accountId: string;
  amount: number;
}

/**
 * The producing side. The group is the account: SQS keeps one account's entries
 * in order and lets different accounts run side by side. The deduplication id is
 * the entry's own, so sending an entry twice within 5 minutes stores it once.
 */
@Injectable()
export class LedgerService {
  constructor(private readonly producer: SqsProducerService) {}

  post(entry: LedgerEntry): Promise<SqsSendResult> {
    return this.producer.send('ledger', {
      body: entry,
      groupId: entry.accountId,
      deduplicationId: entry.id,
    });
  }

  /** In order too: a refused message stops the batch, so none overtakes it. */
  postAll(entries: LedgerEntry[]): Promise<SqsSendResult[]> {
    return this.producer.sendBatch(
      'ledger',
      entries.map(body => ({ body, groupId: body.accountId, deduplicationId: body.id })),
    );
  }
}
