import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Injectable } from '@nestjs/common';
import { SqsDriver } from '../driver';
import { SqsConsumerRegistry } from '../sqs-consumer-registry';
import { SqsHandler } from '../sqs-handler.decorator';
import { SqsHealthIndicator } from '../sqs-health.indicator';
import { SqsQueueRegistry } from '../sqs-queue-registry';
import { VirtualClock } from '../testing/virtual-clock';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { bootApp } from './app';
import { createFakeDriver, deferred, flush } from './helpers';

@Injectable()
class Orders {
  @SqsHandler('orders')
  placed(): void {}
}

/** An indicator over fake queues, for what an in-memory SQS never does. */
function indicator(driver: Partial<SqsDriver>, status: Record<string, unknown> = {}) {
  const clock = new VirtualClock(0);
  const fake = createFakeDriver(driver);
  const queues = { resolve: async (key: string) => ({ key, url: `https://q/${key}`, driver: fake }) };
  const consumer = {
    queue: { key: 'orders' },
    status: () => ({ state: 'running', consecutiveReceiveFailures: 0, stalled: false, ...status }),
  };
  const health = new SqsHealthIndicator(
    { clock },
    queues as unknown as SqsQueueRegistry,
    { getAll: () => [consumer] } as unknown as SqsConsumerRegistry,
  );
  return { health, clock };
}

describe('SqsHealthIndicator', () => {
  it('is up when every queue answers, with what is on it and what its consumer does', async () => {
    const { moduleRef, sqs } = await bootApp([Orders]);
    sqs.createQueue('invoices');
    sqs.sendMessage('invoices', 'waiting');
    const { sqs: result } = await moduleRef.get(SqsHealthIndicator).isHealthy('sqs', { queues: ['invoices'] });
    assert.equal(result.status, 'up');
    assert.equal(result.message, undefined);
    const { consumer, ...orders } = result.queues.orders;
    assert.deepEqual(orders, { status: 'up', latencyMs: 0, messages: 0, messagesInFlight: 0 });
    assert.equal(consumer?.state, 'running');
    assert.deepEqual(result.queues.invoices, { status: 'up', latencyMs: 0, messages: 1, messagesInFlight: 0 });
    await moduleRef.close();
  });

  it('is down when a queue is gone, naming it', async () => {
    const sqs = new InMemorySqs();
    sqs.createQueue('orders');
    const { moduleRef } = await bootApp([Orders], { sqs });
    const result = (await moduleRef.get(SqsHealthIndicator).isHealthy('queues', { queues: ['invoices'] })).queues;
    assert.equal(result.status, 'down');
    assert.match(result.message as string, /^"invoices": .*does not exist/);
    assert.equal(result.queues.orders.status, 'up');
    assert.equal(result.queues.invoices.status, 'down');
    await moduleRef.close();
  });

  it('is down when there is nothing to check', async () => {
    const { moduleRef } = await bootApp([]);
    assert.deepEqual(await moduleRef.get(SqsHealthIndicator).isHealthy(), {
      sqs: {
        status: 'down',
        message: 'Nothing to check: no @SqsHandler is registered and no queues were given.',
        queues: {},
      },
    });
    await moduleRef.close();
  });

  it('is not down because of a consumer you stopped, whose queue it asks about only by name', async () => {
    const { moduleRef } = await bootApp([Orders]);
    await moduleRef.get(SqsConsumerRegistry).get('orders').stop();
    const health = moduleRef.get(SqsHealthIndicator);
    const unnamed = (await health.isHealthy()).sqs;
    assert.equal(unnamed.status, 'up');
    assert.equal(unnamed.queues.orders.latencyMs, undefined);
    assert.equal(unnamed.queues.orders.consumer?.state, 'stopped');
    const named = (await health.isHealthy('sqs', { queues: ['orders'] })).sqs;
    assert.equal(named.queues.orders.latencyMs, 0);
    await moduleRef.close();
  });

  it('is down when SQS does not answer in time, and aborts the request', async () => {
    let signal: AbortSignal | undefined;
    const { health, clock } = indicator({
      getQueueAttributes: (_url, _names, options) => {
        signal = options?.signal;
        return new Promise(() => undefined);
      },
    });
    const checks = Promise.all([health.isHealthy(), health.isHealthy('again')]);
    await flush();
    await clock.advance(5_000);
    const [first, second] = await checks;
    assert.equal(first.sqs.message, '"orders": SQS did not answer within 5000 ms');
    assert.equal(second.again.status, 'down');
    assert.equal(signal?.aborted, true);
  });

  it('shares one round trip between overlapping checks, and asks again for the next', async () => {
    let calls = 0;
    const answer = deferred<Record<string, string>>();
    const { health } = indicator({
      getQueueAttributes: () => {
        calls += 1;
        return answer.promise;
      },
    });
    const checks = [health.isHealthy(), health.isHealthy()];
    await flush();
    answer.resolve({ ApproximateNumberOfMessages: '4', ApproximateNumberOfMessagesNotVisible: '1' });
    const [first] = await Promise.all(checks);
    assert.equal(calls, 1);
    assert.equal(first.sqs.queues.orders.messages, 4);
    await health.isHealthy();
    assert.equal(calls, 2);
  });

  it('reports a failure that is not an Error', async () => {
    const { health } = indicator({ getQueueAttributes: () => Promise.reject('refused') });
    assert.equal((await health.isHealthy()).sqs.message, '"orders": refused');
  });

  it('is down when the consumer keeps failing to receive, or its receive is stuck', async () => {
    const failing = indicator({}, { consecutiveReceiveFailures: 3, lastReceiveError: 'ECONNREFUSED' });
    assert.equal(
      (await failing.health.isHealthy()).sqs.message,
      '"orders": the last 3 receives failed (ECONNREFUSED)',
    );
    const blip = indicator({}, { consecutiveReceiveFailures: 2, lastReceiveError: 'ECONNREFUSED' });
    assert.equal((await blip.health.isHealthy()).sqs.status, 'up');
    const stuck = indicator({}, { stalled: true });
    assert.equal(
      (await stuck.health.isHealthy()).sqs.message,
      '"orders": a receive is stuck: it outlived its deadline',
    );
  });
});
