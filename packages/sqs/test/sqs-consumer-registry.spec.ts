import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Injectable } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { SqsConsumerRegistry } from '../sqs-consumer-registry';
import { SqsHandler } from '../sqs-handler.decorator';
import { SqsMessage } from '../sqs-params.decorators';
import { SqsModule } from '../sqs.module';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { bootApp } from './app';
import { deferred, flush } from './helpers';

function consumers() {
  const received: string[] = [];
  const gate = { wait: undefined as Promise<void> | undefined };

  @Injectable()
  class Consumers {
    @SqsHandler('orders')
    async order(@SqsMessage() order: string): Promise<void> {
      received.push(order);
      await gate.wait;
    }

    @SqsHandler('events.fifo', { concurrency: 5 })
    async event(@SqsMessage() event: string): Promise<void> {
      received.push(event);
      await gate.wait;
    }
  }
  return { received, gate, Consumers };
}

describe('SqsConsumerRegistry', () => {
  it('stops one consumer and starts it again, without touching the others', async () => {
    const { received, Consumers } = consumers();
    const { moduleRef, sqs } = await bootApp([Consumers]);
    const registry = moduleRef.get(SqsConsumerRegistry);
    const orders = registry.get('orders');
    assert.equal(orders.handler, 'Consumers.order');
    assert.equal(orders.queue.name, 'orders');
    assert.equal(orders.status().state, 'running');

    await orders.stop();
    await orders.stop();
    assert.equal(orders.status().state, 'stopped');
    sqs.sendMessage('orders', 'o1');
    sqs.sendMessage('events.fifo', 'e1', { groupId: 'a', deduplicationId: '1' });
    await flush(30);
    assert.deepEqual(received, ['e1']);

    await Promise.all([orders.start(), orders.start()]);
    await sqs.idle();
    assert.deepEqual(received, ['e1', 'o1']);
    await moduleRef.close();
  });

  it('reports what a consumer holds, and stops it as shutdown does', async () => {
    const { received, gate, Consumers } = consumers();
    const work = deferred<void>();
    gate.wait = work.promise;
    const { moduleRef, sqs, clock } = await bootApp([Consumers]);
    const events = moduleRef.get(SqsConsumerRegistry).get('events.fifo');
    assert.deepEqual(events.status(), {
      state: 'running',
      concurrency: 5,
      saturated: false,
      held: 0,
      inFlight: 0,
      abandoned: 0,
      lastReceiveAt: undefined,
      consecutiveReceiveFailures: 0,
      lastReceiveError: undefined,
      stalled: false,
    });
    await events.stop();
    for (const id of ['e1', 'e2', 'e3']) {
      sqs.sendMessage('events.fifo', id, { groupId: 'a', deduplicationId: id });
    }
    await events.start();
    await flush(30);
    const busy = events.status();
    assert.deepEqual([busy.held, busy.inFlight, busy.lastReceiveAt], [3, 1, clock.now()]);

    const stopping = events.stop({ drainTimeoutMs: 1_000 });
    const starting = events.start();
    assert.equal(events.status().state, 'stopping');
    await flush(30);
    assert.equal(events.status().held, 1, 'the waiting messages were released');
    await clock.advance(1_000);
    await stopping;
    await starting;
    assert.equal(events.status().state, 'running', 'start waited for the stop');
    assert.equal(events.status().abandoned, 1, 'the handler it gave up on still runs');
    work.resolve();
    await sqs.idle();
    assert.equal(events.status().abandoned, 0);
    assert.deepEqual(received, ['e1', 'e1', 'e2', 'e3']);
    await moduleRef.close();
  });

  it('counts the messages of a batch, and takes the module defaults without a shutdown option', async () => {
    const work = deferred<void>();

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      async placed(): Promise<void> {
        await work.promise;
      }
    }

    const sqs = new InMemorySqs({ autoCreateQueues: true });
    sqs.createQueue('orders');
    sqs.sendMessage('orders', 'a');
    sqs.sendMessage('orders', 'b');
    const moduleRef = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ driverFactory: sqs.createDriverFactory(), clock: sqs.clock })],
      providers: [Orders],
    }).compile();
    await moduleRef.init();
    await flush(30);
    const orders = moduleRef.get(SqsConsumerRegistry).get('orders');
    const { concurrency, saturated, held, inFlight } = orders.status();
    assert.deepEqual({ concurrency, saturated, held, inFlight }, { concurrency: 1, saturated: true, held: 2, inFlight: 2 });
    work.resolve();
    await sqs.idle();
    await orders.stop({ abortReceive: true });
    assert.equal(orders.status().held, 0);
    await moduleRef.close();
  });

  it('stops and starts every consumer, and none once the application shut down', async () => {
    const { Consumers } = consumers();
    const { moduleRef } = await bootApp([Consumers]);
    const registry = moduleRef.get(SqsConsumerRegistry);
    const states = () => registry.getAll().map(consumer => consumer.status().state);
    await registry.stopAll();
    assert.deepEqual(states(), ['stopped', 'stopped']);
    await registry.startAll();
    assert.deepEqual(states(), ['running', 'running']);
    await moduleRef.close();
    assert.deepEqual(states(), ['stopped', 'stopped']);
    await assert.rejects(registry.startAll(), /consumer of "orders" cannot start: the application is shutting down/);
  });

  it('names the consumed queues when there is no such consumer', async () => {
    const { Consumers } = consumers();
    const app = await bootApp([Consumers]);
    assert.throws(
      () => app.moduleRef.get(SqsConsumerRegistry).get('order'),
      /No @SqsHandler consumes "order" \(consumed queues: "orders", "events\.fifo"\)\./,
    );
    await app.moduleRef.close();
    const empty = await bootApp([], { sqs: new InMemorySqs() });
    assert.throws(() => empty.moduleRef.get(SqsConsumerRegistry).get('orders'), /consumed queues: none/);
    await empty.moduleRef.close();
  });
});
