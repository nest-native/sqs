import { Injectable, Scope } from '@nestjs/common';
import { MessageLog } from '../common/message-log.service';

/**
 * Request-scoped: every message gets an instance of its own, and so does every
 * provider that depends on it, the consumer included. It collects what happened
 * to one message without any other message seeing it.
 */
@Injectable({ scope: Scope.REQUEST })
export class OrderAudit {
  private readonly steps: string[] = [];

  constructor(private readonly log: MessageLog) {}

  step(name: string): void {
    this.steps.push(name);
  }

  close(orderId: string): void {
    this.log.add(`audit ${orderId}: ${this.steps.join(' > ')}`);
  }
}
