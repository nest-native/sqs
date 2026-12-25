import {
  type ArgumentsHost,
  type CallHandler,
  type CanActivate,
  Catch,
  type ExceptionFilter,
  type ExecutionContext,
  Injectable,
  Logger,
  type NestInterceptor,
  type PipeTransform,
} from '@nestjs/common';
import { type SqsContext, SqsProducerService, toDeadLetterMessage } from '@nest-native/sqs';
import { type Observable, tap } from 'rxjs';
import { InvalidPaymentError, type Payment } from './payment';

/**
 * A guard. SQS enhancers run under the `'rpc'` execution context type, so
 * `switchToRpc()` gives the payload and the `SqsContext`. A guard that answers
 * false throws a `ForbiddenException`, which the error mapper then decides about.
 */
@Injectable()
export class TenantGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const message = context.switchToRpc().getContext<SqsContext>();
    return message.getAttributes().tenant === 'acme';
  }
}

/** An interceptor around the handler, for logs, metrics or tracing. */
@Injectable()
export class DurationInterceptor implements NestInterceptor {
  readonly handled: string[] = [];
  private readonly logger = new Logger(DurationInterceptor.name);

  intercept(context: ExecutionContext, next: CallHandler): Observable<unknown> {
    const message = context.switchToRpc().getContext<SqsContext>();
    const startedAt = Date.now();
    return next.handle().pipe(
      tap(() => {
        this.handled.push(message.getMessageId());
        this.logger.log(`${message.getQueue().key} handled in ${Date.now() - startedAt} ms`);
      }),
    );
  }
}

/**
 * A pipe on the payload. `ValidationPipe` with class-validator DTOs, or a Zod
 * schema behind a pipe, goes in the same place.
 */
@Injectable()
export class PaymentPipe implements PipeTransform<unknown, Payment> {
  transform(value: unknown): Payment {
    const { id, amount } = (value ?? {}) as Partial<Payment>;
    if (typeof id !== 'string' || typeof amount !== 'number' || amount <= 0) {
      throw new InvalidPaymentError('A payment needs an id and a positive amount');
    }
    return { id, amount };
  }
}

/**
 * A filter that moves a message that can never succeed to the dead-letter queue
 * at once, instead of after `maxReceiveCount` receives. It is awaited before the
 * message is settled, and it handled the error, so the message is deleted once
 * the copy is sent. If sending the copy fails, the message is retried.
 */
@Catch(InvalidPaymentError)
@Injectable()
export class DeadLetterFilter implements ExceptionFilter<InvalidPaymentError> {
  constructor(private readonly producer: SqsProducerService) {}

  async catch(_error: InvalidPaymentError, host: ArgumentsHost): Promise<void> {
    const message = host.switchToRpc().getContext<SqsContext>();
    await this.producer.send('payments-dlq', toDeadLetterMessage(message));
  }
}
