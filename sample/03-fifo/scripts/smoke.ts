import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsMessageValidationError, SqsProducerService } from '@nest-native/sqs';
import { SqsTestModule, type VirtualClock } from '@nest-native/sqs/testing';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { LedgerConsumer } from '../src/ledger.consumer';
import { LedgerService } from '../src/ledger.service';
import { createInMemorySqs } from '../src/local-sqs';

const QUEUE = 'sample-03-ledger.fifo';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const clock = sqs.clock as VirtualClock;
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ ...sqsOptions, sqs })] },
    { logger: false },
  );
  const ledger = app.get(LedgerService);
  const consumer = app.get(LedgerConsumer);
  const entry = (accountId: string, n: number) => ({ id: `${accountId}-${n}`, accountId, amount: n });
  const of = (accountId: string) => consumer.applied.filter(id => id.startsWith(accountId));

  // 1. ada-1 fails. The entries behind it in ada's group wait with it, and
  //    grace's account is not held up.
  consumer.failOnce.add('ada-1');
  await ledger.postAll([
    entry('ada', 1),
    entry('grace', 1),
    entry('ada', 2),
    entry('grace', 2),
    entry('ada', 3),
  ]);
  await sqs.idle();
  assert.deepEqual(of('ada'), []);
  assert.deepEqual(of('grace'), ['grace-1', 'grace-2']);

  // 2. After the backoff ada-1 comes back first, and the rest follow in order.
  await clock.advance(1_000);
  await sqs.idle();
  assert.deepEqual(of('ada'), ['ada-1', 'ada-2', 'ada-3']);
  assert.deepEqual(sqs.messages(QUEUE), []);

  // 3. The same entry again, within 5 minutes: SQS accepts the send and drops
  //    the duplicate.
  const again = await ledger.post(entry('ada', 3));
  assert.ok(again.messageId);
  await sqs.idle();
  assert.equal(of('ada').length, 3);

  // 4. A FIFO queue needs a group. The producer says so before sending.
  await assert.rejects(
    app.get(SqsProducerService).send('ledger', { body: entry('ada', 4), deduplicationId: 'ada-4' }),
    SqsMessageValidationError,
  );

  await app.close();
  console.log('Sample 03 FIFO smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
