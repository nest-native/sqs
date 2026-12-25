import { Injectable, Logger } from '@nestjs/common';
import { SqsAttributes, SqsHandler, SqsMessage } from '@nest-native/sqs';
import type { Invoice } from './invoices.service';

/** The other end, so the sample shows what arrives. */
@Injectable()
export class InvoicesConsumer {
  readonly received: { type: string; invoice: Invoice }[] = [];
  private readonly logger = new Logger(InvoicesConsumer.name);

  @SqsHandler('invoices', { concurrency: 5 })
  handle(@SqsMessage() invoice: Invoice, @SqsAttributes('type') type: string): void {
    this.received.push({ type, invoice });
    this.logger.log(`${type} ${invoice.id}`);
  }
}
