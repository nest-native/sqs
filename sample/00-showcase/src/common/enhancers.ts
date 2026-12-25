import {
  type ArgumentsHost,
  type CallHandler,
  type CanActivate,
  Catch,
  type ExceptionFilter,
  type ExecutionContext,
  Injectable,
  type NestInterceptor,
  type PipeTransform,
} from '@nestjs/common';
import { type SqsContext, SqsProducerService, toDeadLetterMessage } from '@nest-native/sqs';
import { finalize, type Observable } from 'rxjs';
import { MessageLog } from './message-log.service';

/** A message that can never be processed, however often it is retried. */
export class PoisonMessageError extends Error {
  override readonly name = 'PoisonMessageError';
}

/** Only messages from a known source reach the handler. */
@Injectable()
export class SourceGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const message = context.switchToRpc().getContext<SqsContext>();
    return message.getAttributes().source === 'web';
  }
}

/** Registered globally, so it runs around every handler, batches included. */
@Injectable()
export class TraceInterceptor implements NestInterceptor {
  handled = 0;

  intercept(_context: ExecutionContext, next: CallHandler): Observable<unknown> {
    return next.handle().pipe(
      finalize(() => {
        this.handled += 1;
      }),
    );
  }
}

/** Turns the payload into an order, or reports it as poison. */
@Injectable()
export class OrderPipe implements PipeTransform<unknown, Order> {
  transform(value: unknown): Order {
    const { id, customerId, total } = (value ?? {}) as Partial<Order>;
    if (typeof id !== 'string' || typeof customerId !== 'string' || typeof total !== 'number') {
      throw new PoisonMessageError('Not an order');
    }
    return { id, customerId, total };
  }
}

export interface Order {
  id: string;
  customerId: string;
  total: number;
}

/** Sends a copy of a poison message to the dead-letter queue, on the first attempt. */
@Catch(PoisonMessageError)
@Injectable()
export class DeadLetterFilter implements ExceptionFilter<PoisonMessageError> {
  constructor(
    private readonly producer: SqsProducerService,
    private readonly log: MessageLog,
  ) {}

  async catch(error: PoisonMessageError, host: ArgumentsHost): Promise<void> {
    const message = host.switchToRpc().getContext<SqsContext>();
    await this.producer.send('orders-dlq', toDeadLetterMessage(message));
    this.log.add(`dead-letter: ${error.message}`);
  }
}
