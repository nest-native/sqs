import 'reflect-metadata';
import assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { SqsTestModule } from '@nest-native/sqs/testing';
import { OutboxRelay } from '@nestjs/outbox';
import { AppModule, queueDefinitions, sqsOptions } from '../src/app.module';
import { BillingLedger } from '../src/billing.consumer';
import { createInMemorySqs } from '../src/local-sqs';
import { OrdersService } from '../src/orders.service';

const QUEUE = 'sample-05-orders.fifo';

async function smoke(): Promise<void> {
  const sqs = createInMemorySqs(queueDefinitions);
  const app = await NestFactory.createApplicationContext(
    { module: AppModule, imports: [SqsTestModule.forRoot({ ...sqsOptions, sqs })] },
    { logger: false },
  );
  const orders = app.get(OrdersService);
  const relay = app.get(OutboxRelay);
  const { charges } = app.get(BillingLedger);
  const order = { orderId: 'order-1', customerId: 'acme', total: 150 };

  // 1. The order and its message commit together, and the relay publishes it.
  const id = await orders.place(order);
  await relay.runOnce();
  await sqs.idle();
  assert.deepEqual(charges, [order]);

  // 2. The same envelope delivered again, outside SQS's 5-minute deduplication
  //    window: the inbox knows its id, and billing does not charge twice.
  const envelope = { id, topic: 'orders', key: 'acme', headers: {}, createdAt: 0, payload: order };
  sqs.sendMessage(QUEUE, JSON.stringify(envelope), { groupId: 'acme', deduplicationId: 'again' });
  await sqs.idle();
  assert.deepEqual(sqs.messages(QUEUE), []);
  assert.deepEqual(charges, [order]);

  // 3. A transaction that rolls back takes its message with it.
  await assert.rejects(
    orders.place({ ...order, orderId: 'order-2' }, () => {
      throw new Error('payment declined');
    }),
    /payment declined/,
  );
  assert.equal((await relay.runOnce()).claimed, 0);
  await sqs.idle();
  assert.equal(orders.orders.has('order-2'), false);
  assert.deepEqual(charges, [order]);

  await app.close();
  console.log('Sample 05 outbox smoke test passed.');
}

void smoke().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
