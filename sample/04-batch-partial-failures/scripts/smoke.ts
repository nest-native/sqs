import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsProducerService } from '@nest-native/sqs';
import { SqsTestModule, type VirtualClock } from '@nest-native/sqs/testing';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { createInMemorySqs } from '../src/local-sqs';
import { ReadingsStore } from '../src/readings.store';

const QUEUE = 'sample-04-readings';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const clock = sqs.clock as VirtualClock;
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ ...sqsOptions, sqs })] },
    { logger: false },
  );
  const store = app.get(ReadingsStore);
  const producer = app.get(SqsProducerService);
  const readings = (prefix: string, count: number) =>
    Array.from({ length: count }, (_, n) => ({ body: { sensorId: `${prefix}-${n}`, celsius: 20 } }));

  // 1. Ten messages, one insert. The refused reading is the only one left on
  //    the queue: the other nine were deleted.
  store.refused.add('a-3');
  await producer.sendBatch('readings', readings('a', 10));
  await sqs.idle();
  assert.deepEqual(store.inserts, [10]);
  assert.equal(store.rows.length, 9);
  assert.deepEqual(
    sqs.messages(QUEUE).map(({ body }) => JSON.parse(body).sensorId),
    ['a-3'],
  );

  // 2. It comes back alone after its backoff.
  store.refused.clear();
  await clock.advance(1_000);
  await sqs.idle();
  assert.deepEqual(store.inserts, [10, 1]);
  assert.equal(store.rows.length, 10);
  assert.deepEqual(sqs.messages(QUEUE), []);

  // 3. A handler that throws deletes nothing: every message is retried.
  store.offline = true;
  await producer.sendBatch('readings', readings('b', 3));
  await sqs.idle();
  assert.equal(sqs.messages(QUEUE).length, 3);
  store.offline = false;
  await clock.advance(1_000);
  await sqs.idle();
  assert.equal(store.rows.length, 13);
  assert.deepEqual(sqs.messages(QUEUE), []);

  await app.close();
  console.log('Sample 04 batch smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
