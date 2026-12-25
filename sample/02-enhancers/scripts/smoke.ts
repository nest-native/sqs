import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsTestModule, type VirtualClock } from '@nest-native/sqs/testing';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { DurationInterceptor } from '../src/enhancers';
import { createInMemorySqs } from '../src/local-sqs';
import { PaymentsConsumer } from '../src/payments.consumer';

const QUEUE = 'sample-02-payments';
const DLQ = 'sample-02-payments-dlq';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const clock = sqs.clock as VirtualClock;
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ ...sqsOptions, sqs })] },
    { logger: false },
  );
  const consumer = app.get(PaymentsConsumer);
  const send = (body: unknown, tenant = 'acme') =>
    sqs.sendMessage(QUEUE, JSON.stringify(body), { attributes: { tenant } });

  // 1. Through the guard, the interceptor and the pipe, and deleted afterwards.
  const messageId = send({ id: 'pay-1', amount: 150, extra: 'dropped by the pipe' });
  await sqs.idle();
  assert.deepEqual(consumer.captured, [{ id: 'pay-1', amount: 150 }]);
  assert.deepEqual(app.get(DurationInterceptor).handled, [messageId]);
  assert.deepEqual(sqs.messages(QUEUE), []);

  // 2. The guard refuses another tenant's message; the error mapper drops it.
  send({ id: 'pay-2', amount: 10 }, 'globex');
  await sqs.idle();
  assert.equal(consumer.captured.length, 1);
  assert.deepEqual(sqs.messages(QUEUE), []);

  // 3. The pipe rejects a payload no retry can fix, and the filter moves it to
  //    the dead-letter queue on the first attempt.
  send({ id: 'pay-3', amount: -1 });
  await sqs.idle();
  assert.deepEqual(sqs.messages(QUEUE), []);
  assert.deepEqual(sqs.messages(DLQ).map(({ body }) => JSON.parse(body)), [{ id: 'pay-3', amount: -1 }]);

  // 4. A transient failure is retried after 1 second, then after 2.
  consumer.outages = 2;
  send({ id: 'pay-4', amount: 30 });
  await sqs.idle();
  await clock.advance(999);
  assert.equal(consumer.outages, 1, 'not retried before its backoff');
  await clock.advance(1);
  await sqs.idle();
  assert.equal(consumer.outages, 0);
  await clock.advance(2_000);
  await sqs.idle();
  assert.equal(consumer.captured.at(-1)?.id, 'pay-4');

  // 5. One that keeps failing reaches the dead-letter queue through the queue's
  //    redrive policy, after three receives. SQS moves it, not the application.
  consumer.outages = Number.POSITIVE_INFINITY;
  send({ id: 'pay-5', amount: 40 });
  for (let attempt = 0; attempt < 4; attempt += 1) {
    await sqs.idle();
    await clock.advance(60_000);
  }
  assert.deepEqual(sqs.messages(QUEUE), []);
  const dead = sqs.messages(DLQ).at(-1);
  assert.equal(JSON.parse(dead?.body ?? '{}').id, 'pay-5');
  assert.equal(dead?.deadLetterSourceArn, sqs.queueArn(QUEUE));

  await app.close();
  console.log('Sample 02 enhancers smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
