import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Injectable } from '@nestjs/common';
import {
  NonRetryableMessageError,
  Outbox,
  OutboxDeadLetters,
  OutboxEnvelope,
  OutboxInbox,
  OutboxMessage,
  OutboxModule,
  OutboxRelay,
} from '@nestjs/outbox';
import { SqsBatchFailure } from '../driver';
import { SqsOutboxTransport, SqsOutboxTransportOptions } from '../outbox/sqs-outbox.transport';
import { SqsHandler } from '../sqs-handler.decorator';
import { SqsMessage } from '../sqs-params.decorators';
import { SqsOutgoingMessage, SqsProducerService } from '../sqs-producer.service';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { bootApp } from './app';

const signal = new AbortController().signal;

function message(overrides: Partial<OutboxMessage> = {}): OutboxMessage {
  return {
    id: '0198c0de-0000-7000-8000-000000000001',
    topic: 'orders',
    payload: { orderId: 7 },
    headers: { tenant: 'acme' },
    key: 'customer-1',
    createdAt: 1_700_000_000_000,
    availableAt: 1_700_000_000_000,
    attempts: 0,
    lastError: null,
    ...overrides,
  };
}

/** Publish through the transport on an in-memory SQS, and return the queue's messages. */
async function publish(queueName: string, outgoing: OutboxMessage, options?: SqsOutboxTransportOptions) {
  const app = await bootApp([]);
  const transport = new (SqsOutboxTransport(options))(app.moduleRef.get(SqsProducerService));
  await transport.publish(outgoing, { signal });
  const received = await app.sqs.createDriverFactory()({}, 'default').receiveMessages({
    queueUrl: (await app.moduleRef.get(SqsProducerService).resolveQueue(queueName)).url,
    maxMessages: 10,
    waitTimeSeconds: 0,
  });
  await app.moduleRef.close();
  return received;
}

/** A transport whose producer fails with `error`. */
function failing(error: unknown) {
  const producer = {
    resolveQueue: async () => ({ isFifo: false }),
    send: () => Promise.reject(error),
  } as unknown as SqsProducerService;
  return (async () => new (SqsOutboxTransport())(producer).publish(message(), { signal }))();
}

describe('SqsOutboxTransport', () => {
  it('publishes the envelope to the queue named by the topic', async () => {
    const [sent] = await publish('orders', message());
    assert.deepEqual(JSON.parse(sent.Body as string), {
      id: '0198c0de-0000-7000-8000-000000000001',
      topic: 'orders',
      key: 'customer-1',
      headers: { tenant: 'acme' },
      createdAt: 1_700_000_000_000,
      payload: { orderId: 7 },
    });
    assert.equal(sent.Attributes?.MessageGroupId, undefined);
    assert.equal(sent.MessageAttributes, undefined);
  });

  it('takes the queue and the message attributes from the options', async () => {
    const attributes = ({ topic }: OutboxMessage) => ({ topic });
    const [fixed] = await publish('events', message(), { queue: 'events', attributes });
    assert.equal(fixed.MessageAttributes?.topic.StringValue, 'orders');
    const [routed] = await publish('orders-eu', message(), { queue: ({ topic }) => `${topic}-eu` });
    assert.ok(routed);
  });

  it('keeps the order of a key on a FIFO queue, and deduplicates by the message id', async () => {
    const [sent] = await publish('orders.fifo', message(), { queue: 'orders.fifo' });
    assert.equal(sent.Attributes?.MessageGroupId, 'customer-1');
    assert.equal(sent.Attributes?.MessageDeduplicationId, message().id);
  });

  it('gives a message without a key a group of its own, and hashes a key SQS would refuse', async () => {
    const [keyless] = await publish('orders.fifo', message({ key: null }), { queue: 'orders.fifo' });
    assert.equal(keyless.Attributes?.MessageGroupId, message().id);
    const [spaced] = await publish('orders.fifo', message({ key: 'São Paulo 1' }), { queue: 'orders.fifo' });
    assert.match(spaced.Attributes?.MessageGroupId as string, /^sha256:[0-9a-f]{64}$/);
  });

  it('uses fair queues on a standard queue only when asked, and only for a key', async () => {
    const groups: (string | undefined)[] = [];
    const producer = {
      resolveQueue: async () => ({ isFifo: false }),
      send: async (_queue: string, sent: SqsOutgoingMessage) => {
        groups.push(sent.groupId);
      },
    } as unknown as SqsProducerService;
    for (const [options, key] of [
      [{}, 'customer-1'],
      [{ fairQueues: true }, 'customer-1'],
      [{ fairQueues: true }, null],
    ] as const) {
      await new (SqsOutboxTransport(options))(producer).publish(message({ key }), { signal });
    }
    assert.deepEqual(groups, [undefined, 'customer-1', undefined]);
  });

  it('dead-letters a message SQS can never accept', async () => {
    await assert.rejects(
      publish('orders', message({ payload: 'x'.repeat(1_048_577) })),
      (error: Error) => error instanceof NonRetryableMessageError && /over the 1048576-byte limit/.test(error.message),
    );
    const refused = Object.assign(new Error('bad'), { name: 'InvalidMessageContents' });
    await assert.rejects(failing(refused), (error: Error) => {
      assert.ok(error instanceof NonRetryableMessageError);
      assert.equal((error as { cause?: unknown }).cause, refused);
      return true;
    });
  });

  it('reads the reason of a refused entry', async () => {
    const refusals: [string, boolean][] = [
      ['InvalidParameterValue', true],
      ['InternalError', false],
    ];
    for (const [code, permanent] of refusals) {
      const failure: SqsBatchFailure = { id: '0', code, senderFault: permanent };
      const sqs = new InMemorySqs({ autoCreateQueues: true });
      const factory = sqs.createDriverFactory();
      sqs.createDriverFactory = () => (...args) =>
        Object.assign(factory(...args), { sendMessages: async () => ({ successful: [], failed: [failure] }) });
      const app = await bootApp([], { sqs });
      const transport = new (SqsOutboxTransport())(app.moduleRef.get(SqsProducerService));
      await assert.rejects(
        async () => transport.publish(message(), { signal }),
        (error: Error) => error instanceof NonRetryableMessageError === permanent,
      );
      await app.moduleRef.close();
    }
  });

  it('leaves every other failure to the relay', async () => {
    const throttled = Object.assign(new Error('slow down'), { name: 'ThrottlingException' });
    await assert.rejects(failing(throttled), error => error === throttled);
    await assert.rejects(failing(null), error => error === null);
  });

  it('works inside OutboxModule: from Outbox.add() to a handler that deduplicates', async () => {
    const handled: unknown[] = [];

    @Injectable()
    class Orders {
      constructor(private readonly inbox: OutboxInbox) {}

      @SqsHandler('orders.fifo')
      async placed(@SqsMessage() { id, payload }: OutboxEnvelope): Promise<void> {
        await this.inbox.process('orders', id, () => handled.push(payload));
      }
    }

    const { moduleRef, sqs } = await bootApp([Orders], { queues: { orders: 'orders.fifo' } }, [
      OutboxModule.forRoot({
        transports: { sqs: SqsOutboxTransport() },
        relay: { enabled: false },
        retry: false,
      }),
    ]);
    const outbox = moduleRef.get(Outbox);
    await outbox.add({}, { topic: 'orders', payload: { orderId: 1 }, key: 'a' });
    await outbox.add({}, { topic: 'orders', payload: { orderId: 2 }, key: 'a' });
    await outbox.add({}, { topic: 'orders', payload: 'x'.repeat(1_048_577), key: 'b' });
    await moduleRef.get(OutboxRelay).runOnce();
    await sqs.idle();
    assert.deepEqual(handled, [{ orderId: 1 }, { orderId: 2 }]);
    const dead = await moduleRef.get(OutboxDeadLetters).list();
    assert.equal(dead.length, 1);
    await moduleRef.close();
  });
});
