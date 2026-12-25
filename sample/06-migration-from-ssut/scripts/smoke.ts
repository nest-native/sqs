import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsTestModule, type VirtualClock } from '@nest-native/sqs/testing';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { createInMemorySqs } from '../src/local-sqs';
import { OrdersHandler } from '../src/orders.handler';
import { OrdersProducer } from '../src/orders.producer';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ ...sqsOptions, sqs })] },
    { logger: false },
  );
  const handler = app.get(OrdersHandler);
  const producer = app.get(OrdersProducer);

  // 1. The producer reaches both handlers, and what they handled is deleted.
  await producer.place({ id: 'order-1' });
  await sqs.idle();
  assert.deepEqual(handler.handled, ['order-1']);
  assert.deepEqual(handler.audited, ['order-1']);
  assert.deepEqual(sqs.messages('sample-06-orders'), []);
  assert.deepEqual(sqs.messages('sample-06-audit'), []);

  // 2. A batch handler acknowledges in part: the marked message is retried.
  handler.failAuditOnce = 'order-2';
  await producer.place({ id: 'order-2' });
  await sqs.idle();
  assert.deepEqual(handler.audited, ['order-1']);
  assert.equal(sqs.messages('sample-06-audit').length, 1);
  await (sqs.clock as VirtualClock).advance(1_000);
  await sqs.idle();
  assert.deepEqual(handler.audited, ['order-1', 'order-2']);
  assert.deepEqual(sqs.messages('sample-06-audit'), []);

  await app.close();
  console.log('Sample 06 migration smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
