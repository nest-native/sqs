import 'reflect-metadata';
import assert from 'node:assert/strict';
import { type DynamicModule, Injectable, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { SqsModule } from '@nest-native/sqs';
import { type InMemorySqs, type VirtualClock } from '@nest-native/sqs/testing';
import { AnalyticsConsumer } from '../src/analytics/analytics.consumer';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { TraceInterceptor } from '../src/common/enhancers';
import { MessageLog } from '../src/common/message-log.service';
import { createInMemorySqs } from '../src/local-sqs';
import { NotificationsConsumer } from '../src/notifications/notifications.consumer';
import { OperationsService } from '../src/operations/operations.service';
import { OrdersService } from '../src/orders/orders.service';
import { until } from '../src/until';

/** Stands in for `ConfigService`. */
@Injectable()
class QueueConfig {
  readonly options = sqsOptions;
}

@Module({ providers: [QueueConfig], exports: [QueueConfig] })
class ConfigModule {}

/**
 * What `SqsTestModule` does, spelled out on `forRootAsync()`: the options come
 * from an injected provider, and the driver and the clock are the in-memory ones.
 */
function sqsModule(sqs: InMemorySqs): DynamicModule {
  return SqsModule.forRootAsync({
    imports: [ConfigModule],
    inject: [QueueConfig],
    useFactory: (config: QueueConfig) => ({
      ...config.options,
      driverFactory: sqs.createDriverFactory(),
      clock: sqs.clock,
      shutdown: { abortReceive: true },
    }),
  });
}

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const clock = sqs.clock as VirtualClock;
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [sqsModule(sqs)] },
    { logger: false },
  );
  const orders = app.get(OrdersService);
  const operations = app.get(OperationsService);
  const { entries } = app.get(MessageLog);
  const expectLog = (...expected: string[]) => {
    assert.deepEqual([...entries].sort(), expected.sort());
    entries.length = 0;
  };

  // 1. An order runs through the guard, the pipe and a request-scoped consumer,
  //    and on to two more queues.
  await orders.place({ id: 'o-1', customerId: 'ada', total: 150 });
  await sqs.idle();
  expectLog(
    'audit o-1: receive 1 > notify > analyse',
    'notified ada of o-1, attempt 1',
    'stored o-1',
  );
  assert.equal(app.get(TraceInterceptor).handled, 3, 'the global interceptor saw every handler');

  // 2. A poison message goes to the dead-letter queue on the first attempt.
  sqs.sendMessage('showcase-orders', '"not an order"', { attributes: { source: 'web' } });
  await sqs.idle();
  expectLog('dead-letter: Not an order');
  assert.equal(sqs.messages('showcase-orders-dlq').length, 1);

  // 3. A notification fails: ada's next one waits behind it, grace's does not.
  app.get(NotificationsConsumer).failOnce.add('o-2');
  for (const [id, customerId] of [
    ['o-2', 'ada'],
    ['o-3', 'ada'],
    ['o-4', 'grace'],
  ]) {
    await orders.place({ id, customerId, total: 10 });
    await sqs.idle();
  }
  const notified = () => entries.filter(entry => entry.startsWith('notified'));
  assert.deepEqual(notified(), ['notified grace of o-4, attempt 1']);
  await clock.advance(1_000);
  await sqs.idle();
  assert.deepEqual(
    notified().map(entry => entry.replace(/, attempt \d+$/, '')),
    ['notified grace of o-4', 'notified ada of o-2', 'notified ada of o-3'],
  );
  entries.length = 0;

  // 4. Orders pile up while analytics is paused, and come back as one batch. The
  //    refused one is retried alone.
  const analytics = app.get(AnalyticsConsumer);
  await operations.pause('analytics');
  for (const id of ['o-5', 'o-6', 'o-7']) {
    await orders.place({ id, customerId: 'grace', total: 10 });
  }
  analytics.refused.add('o-6');
  await until(() => sqs.messages('showcase-analytics').length === 3);
  entries.length = 0;
  await operations.resume('analytics');
  await sqs.idle();
  assert.deepEqual(entries.filter(entry => entry.startsWith('stored')), ['stored o-5, o-7']);
  analytics.refused.clear();
  await clock.advance(1_000);
  await sqs.idle();
  assert.equal(entries.at(-1), 'stored o-6');

  // 5. The health check asks SQS about every queue.
  const { sqs: healthy } = await operations.health();
  assert.equal(healthy.status, 'up');
  sqs.deny('GetQueueAttributes');
  assert.equal((await operations.health()).sqs.status, 'down');

  await app.close();
  console.log('Sample 00 showcase smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
