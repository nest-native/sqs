import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsBatchSendError, SqsMessageValidationError, SqsProducerService } from '@nest-native/sqs';
import { SqsTestModule, type VirtualClock } from '@nest-native/sqs/testing';
import { AppModule, queueDefinitions, queues } from '../src/app.module';
import { InvoicesConsumer } from '../src/invoices.consumer';
import { InvoicesService } from '../src/invoices.service';
import { createInMemorySqs } from '../src/local-sqs';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ sqs, queues })] },
    { logger: false },
  );
  const invoices = app.get(InvoicesService);
  const producer = app.get(SqsProducerService);
  const { received } = app.get(InvoicesConsumer);
  const invoice = { id: 'inv-1', customerId: 'acme', total: 150 };

  // 1. One message, with its attributes.
  const { messageId } = await invoices.issue(invoice);
  assert.ok(messageId);
  await sqs.idle();
  assert.deepEqual(received, [{ type: 'InvoiceIssued', invoice }]);

  // 2. A delayed message stays invisible until its delay is up. The test moves
  //    the clock instead of sleeping.
  await invoices.remind(invoice, 60);
  await sqs.idle();
  assert.equal(received.length, 1);
  await (sqs.clock as VirtualClock).advance(60_000);
  await sqs.idle();
  assert.equal(received[1].type, 'InvoiceReminder');

  // 3. A batch of any size: 25 messages are three requests.
  const batch = Array.from({ length: 25 }, (_, index) => ({ ...invoice, id: `batch-${index}` }));
  assert.equal((await invoices.issueAll(batch)).length, 25);
  await sqs.idle();
  assert.equal(received.length, 27);

  // 4. A message SQS would refuse never leaves: the error names the rule.
  await assert.rejects(
    producer.send('invoices', { body: invoice, delaySeconds: 901 }),
    (error: Error) => error instanceof SqsMessageValidationError && /900/.test(error.message),
  );

  // 5. A request that fails leaves its messages uncertain, and the error says
  //    which ones: they may or may not be in the queue.
  sqs.deny('SendMessageBatch');
  await assert.rejects(invoices.issueAll(batch.slice(0, 2)), (error: Error) => {
    assert.ok(error instanceof SqsBatchSendError);
    assert.deepEqual(error.successful, []);
    assert.deepEqual(error.uncertain, [0, 1]);
    return true;
  });

  await app.close();
  console.log('Sample 01 producer smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
