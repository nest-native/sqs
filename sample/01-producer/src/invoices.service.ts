import { Injectable } from '@nestjs/common';
import { SqsProducerService, type SqsSendResult } from '@nest-native/sqs';

export interface Invoice {
  id: string;
  customerId: string;
  total: number;
}

/**
 * The producing side. Queues are named by their logical key, `invoices`, and
 * nothing has to be registered before sending to one.
 */
@Injectable()
export class InvoicesService {
  constructor(private readonly producer: SqsProducerService) {}

  /** One message. The object is sent as JSON; attributes travel next to the body. */
  issue(invoice: Invoice): Promise<SqsSendResult> {
    return this.producer.send('invoices', {
      body: invoice,
      attributes: { type: 'InvoiceIssued', version: 2 },
    });
  }

  /** A standard queue can hold a message back, for at most 15 minutes. */
  remind(invoice: Invoice, delaySeconds: number): Promise<SqsSendResult> {
    return this.producer.send('invoices', {
      body: invoice,
      attributes: { type: 'InvoiceReminder' },
      delaySeconds,
    });
  }

  /**
   * Any number of messages: they are split into requests of at most 10 messages
   * and 1 MiB. When SQS does not accept every one, this rejects with a
   * `SqsBatchSendError` that says what happened to each, by its index.
   */
  issueAll(invoices: Invoice[]): Promise<SqsSendResult[]> {
    return this.producer.sendBatch(
      'invoices',
      invoices.map(body => ({ body, attributes: { type: 'InvoiceIssued', version: 2 } })),
    );
  }
}
