import type { Message } from '@aws-sdk/client-sqs';
import { Injectable, Logger } from '@nestjs/common';
import { type SqsBatchContext, SqsCtx, SqsHandler, SqsRawMessage } from '@nest-native/sqs';

export interface Order {
  id: string;
}

/**
 * The handler class of an `@ssut/nestjs-sqs` application, ported with the
 * smallest change: the decorator's name, and `@SqsRawMessage()` on the
 * parameter. The bodies are the same as before.
 */
@Injectable()
export class OrdersHandler {
  readonly handled: string[] = [];
  readonly audited: string[] = [];
  /** An order whose audit fails once. */
  failAuditOnce?: string;
  private readonly logger = new Logger(OrdersHandler.name);

  // before: @SqsMessageHandler('orders', false)
  @SqsHandler('orders')
  async handleMessage(@SqsRawMessage() message: Message): Promise<void> {
    const order = JSON.parse(message.Body ?? '') as Order;
    this.handled.push(order.id);
    this.logger.log(`Handled ${order.id}`);
  }

  // before: @SqsMessageHandler('audit', true), returning the messages to acknowledge
  @SqsHandler('audit', { batch: true })
  async handleBatch(@SqsCtx() context: SqsBatchContext): Promise<void> {
    for (const message of context.messages) {
      const order = JSON.parse(message.getBody()) as Order;
      if (order.id === this.failAuditOnce) {
        this.failAuditOnce = undefined;
        // Mark what to retry, instead of returning what to delete.
        context.fail(message);
        continue;
      }
      this.audited.push(order.id);
    }
  }
}
