# @nest-native/sqs

Decorator-first NestJS integration for Amazon SQS, built directly on
`@aws-sdk/client-sqs`.

> **Status: `0.2.1` (`0.x`)**. Minor versions may change the API until `1.0.0`;
> the changelog says what to do when one does.

```bash
npm i @nest-native/sqs @aws-sdk/client-sqs
```

It needs Node.js 22.12 or newer, NestJS 11 or 12, and `@aws-sdk/client-sqs`
3.600.0 or newer. The package itself has no dependencies.

## Example

```ts
import { Injectable, Module } from '@nestjs/common';
import { SqsHandler, SqsMessage, SqsModule, SqsProducerService } from '@nest-native/sqs';

@Injectable()
export class OrdersConsumer {
  @SqsHandler('orders')
  async placed(@SqsMessage() order: OrderPlaced): Promise<void> {
    // returning deletes the message; throwing retries it after a backoff
  }
}

@Injectable()
export class OrdersService {
  constructor(private readonly sqs: SqsProducerService) {}

  place(order: OrderPlaced) {
    return this.sqs.send('orders', { body: order, attributes: { type: 'OrderPlaced' } });
  }
}

@Module({
  imports: [
    SqsModule.forRoot({
      client: { region: 'eu-west-1' },
      queues: { orders: { name: 'orders-prod', concurrency: 5 } },
    }),
  ],
  providers: [OrdersConsumer, OrdersService],
})
export class AppModule {}
```

Call `app.enableShutdownHooks()` so a `SIGTERM` drains the consumers.

A consumer handles one message at a time by default. Raise `concurrency` when
your handler can run in parallel.

## Documentation

**[nest-native.dev/sqs](https://nest-native.dev/sqs/)**

| | |
| --- | --- |
| [Quick Start](https://nest-native.dev/sqs/docs/quick-start/) | install, consume, produce |
| [Migrating from `@ssut/nestjs-sqs`](https://nest-native.dev/sqs/docs/migration/) | what maps to what, and what behaves differently |
| [Consumers](https://nest-native.dev/sqs/docs/consumers/) | parameters, options, the handler timeout |
| [Errors and Retries](https://nest-native.dev/sqs/docs/errors-and-retries/) | the backoff, the error mapper, dead letters |
| [FIFO Queues](https://nest-native.dev/sqs/docs/fifo-queues/) | order per message group |
| [Batch Handlers](https://nest-native.dev/sqs/docs/batch-handlers/) | partial failures with `ctx.fail()` |
| [Visibility Heartbeat](https://nest-native.dev/sqs/docs/visibility-heartbeat/) and [Graceful Shutdown](https://nest-native.dev/sqs/docs/graceful-shutdown/) | keeping and releasing messages |
| [Producer](https://nest-native.dev/sqs/docs/producer/) | `send`, `sendBatch`, and what each error means |
| [Transactional Outbox](https://nest-native.dev/sqs/docs/outbox/) | `@nest-native/sqs/outbox`, for `@nestjs/outbox` |
| [Module](https://nest-native.dev/sqs/docs/module/), [Operations](https://nest-native.dev/sqs/docs/operations/), [Emulators](https://nest-native.dev/sqs/docs/emulators/) | configuration, health, IAM, local development |
| [Testing](https://nest-native.dev/sqs/docs/testing/) | an in-memory SQS on a virtual clock |
| [Samples](https://github.com/nest-native/sqs/tree/main/sample) | seven small applications that run in memory |

## License

MIT © 2026 Rodrigo Nogueira.
