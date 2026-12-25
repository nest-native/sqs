import { Injectable, UseFilters, UseGuards, UseInterceptors } from '@nestjs/common';
import { type SqsContext, SqsCtx, SqsHandler, SqsMessage } from '@nest-native/sqs';
import { DeadLetterFilter, DurationInterceptor, PaymentPipe, TenantGuard } from './enhancers';
import { DuplicatePaymentError, type Payment } from './payment';

/**
 * The enhancers wrap an `@SqsHandler` as they wrap an HTTP route: guard,
 * interceptor, pipe, handler, and the filter around all of them.
 */
@Injectable()
@UseGuards(TenantGuard)
export class PaymentsConsumer {
  readonly captured: Payment[] = [];
  /** How many times the payment provider still fails before it recovers. */
  outages = 0;

  @SqsHandler('payments')
  @UseInterceptors(DurationInterceptor)
  @UseFilters(DeadLetterFilter)
  async capture(
    @SqsMessage(PaymentPipe) payment: Payment,
    @SqsCtx() context: SqsContext,
  ): Promise<void> {
    if (this.outages > 0) {
      this.outages -= 1;
      throw new Error(`Provider unavailable, attempt ${context.getReceiveCount()}`);
    }
    if (this.captured.some(({ id }) => id === payment.id)) {
      throw new DuplicatePaymentError(payment.id);
    }
    this.captured.push(payment);
  }
}
