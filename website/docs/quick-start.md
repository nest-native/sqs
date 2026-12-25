# Quick Start

## Install

```bash
npm i @nest-native/sqs @aws-sdk/client-sqs
```

`@nestjs/common`, `@nestjs/core`, `reflect-metadata` and `rxjs` are peers a Nest
application already has. The package needs Node.js 22.12 or newer; see the
[Support Policy](support-policy.md).

## Register the module

```ts
import { Module } from '@nestjs/common';
import { SqsModule } from '@nest-native/sqs';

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

Credentials come from the AWS SDK's usual chain: environment variables, a
profile, or the role of the task or instance. Handlers and producers name the
queue by its key, `orders`. [Module](module.md) covers `forRootAsync()`, several
regions, and URLs.

## Consume

```ts
import { Injectable } from '@nestjs/common';
import { SqsHandler, SqsMessage } from '@nest-native/sqs';

@Injectable()
export class OrdersConsumer {
  @SqsHandler('orders')
  async placed(@SqsMessage() order: OrderPlaced): Promise<void> {
    // returning deletes the message; throwing retries it after a backoff
  }
}
```

## Produce

```ts
import { Injectable } from '@nestjs/common';
import { SqsProducerService } from '@nest-native/sqs';

@Injectable()
export class OrdersService {
  constructor(private readonly sqs: SqsProducerService) {}

  place(order: OrderPlaced) {
    return this.sqs.send('orders', { body: order, attributes: { type: 'OrderPlaced' } });
  }
}
```

## Drain on shutdown

```ts
const app = await NestFactory.create(AppModule);
app.enableShutdownHooks();
```

With shutdown hooks on, `SIGTERM` lets the handlers in flight finish before the
process exits. See [Graceful Shutdown](graceful-shutdown.md).

## Run it without AWS

In tests, `SqsTestModule` runs the same handlers against an
[in-memory SQS](testing.md). For local development, point the client at an
[emulator](emulators.md).

## Next

- [Consumers](consumers.md): the parameters, the options, and timeouts.
- [Errors and Retries](errors-and-retries.md): what happens when a handler throws.
- [Samples](samples/index.md): seven small applications to read and run.
