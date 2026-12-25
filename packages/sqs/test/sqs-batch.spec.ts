import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Injectable, PipeTransform, UsePipes } from '@nestjs/common';
import { SqsReceivedMessage } from '../driver';
import { SqsBatchContext } from '../sqs-batch-context';
import { SqsContext } from '../sqs-context';
import { SqsHandler } from '../sqs-handler.decorator';
import { SqsAttributes, SqsCtx, SqsMessage, SqsRawMessage } from '../sqs-params.decorators';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { bootApp } from './app';
import { deferred, flush } from './helpers';

const NO_JITTER = { retryBackoff: { initialDelaySeconds: 2, jitter: 'none' as const } };

type Order = { id: number };

/** A queue holding `{ id: 1 }` … `{ id: count }` before any consumer starts. */
function filledQueue(count: number, name = 'orders', groupOf?: (id: number) => string): InMemorySqs {
  const sqs = new InMemorySqs({ autoCreateQueues: true });
  sqs.createQueue(name, name.endsWith('.fifo') ? { FifoQueue: 'true', ContentBasedDeduplication: 'true' } : {});
  for (let id = 1; id <= count; id += 1) {
    sqs.sendMessage(name, JSON.stringify({ id }), groupOf ? { groupId: groupOf(id) } : {});
  }
  return sqs;
}

/** The ids of the messages still on a queue. */
function left(sqs: InMemorySqs, name = 'orders'): number[] {
  return sqs.messages(name).map(message => (JSON.parse(message.body) as Order).id);
}

describe('@SqsHandler({ batch: true })', () => {
  it('takes the messages of one receive in one call, and deletes them when it returns', async () => {
    const calls: { orders: unknown; ids: unknown; types: unknown; raw: SqsReceivedMessage[]; ctx: SqsBatchContext }[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      placed(
        @SqsMessage() orders: Order[],
        @SqsMessage('id') ids: number[],
        @SqsAttributes('type') types: string[],
        @SqsRawMessage() raw: SqsReceivedMessage[],
        @SqsCtx() ctx: SqsBatchContext,
      ): void {
        calls.push({ orders, ids, types, raw, ctx });
      }
    }

    const sqs = filledQueue(3);
    const { moduleRef } = await bootApp([Orders], { sqs });
    await sqs.idle();

    assert.equal(calls.length, 1);
    const [{ orders, ids, types, raw, ctx }] = calls;
    assert.deepEqual(orders, [{ id: 1 }, { id: 2 }, { id: 3 }]);
    assert.deepEqual(ids, [1, 2, 3]);
    assert.deepEqual(types, [undefined, undefined, undefined]);
    assert.deepEqual(raw.map(message => message.Body), ['{"id":1}', '{"id":2}', '{"id":3}']);
    assert.equal(ctx.getQueue().key, 'orders');
    assert.deepEqual(ctx.messages.map(message => message.getMessageId()), raw.map(message => message.MessageId));
    assert.deepEqual(left(sqs), []);
    await moduleRef.close();
  });

  it('caps a batch with maxMessages, and counts batches, not messages, as concurrency', async () => {
    const gate = deferred<void>();
    const sizes: number[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true, maxMessages: 2, concurrency: 2 })
      async placed(@SqsMessage() orders: Order[]): Promise<void> {
        sizes.push(orders.length);
        await gate.promise;
      }
    }

    const sqs = filledQueue(6);
    const { moduleRef } = await bootApp([Orders], { sqs });
    await flush(30);
    assert.deepEqual(sizes, [2, 2], 'two batches of two hold both slots');
    gate.resolve();
    await sqs.idle();
    assert.deepEqual(sizes, [2, 2, 2]);
    await moduleRef.close();
  });

  it('retries only the messages marked as failed, each after its own backoff', async () => {
    const batches: number[][] = [];
    const mapped: string[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      placed(@SqsMessage() orders: Order[], @SqsCtx() ctx: SqsBatchContext): void {
        batches.push(orders.map(order => order.id));
        orders.forEach(({ id }, index) => {
          if (batches.length === 1 && id === 2) {
            ctx.fail(ctx.messages[index], new Error('no stock'));
          }
          if (batches.length === 1 && id === 3) {
            ctx.fail(ctx.messages[index].getMessageId());
          }
        });
      }
    }

    const sqs = filledQueue(4);
    const { moduleRef, clock, logs } = await bootApp([Orders], {
      sqs,
      ...NO_JITTER,
      errorMapper: (error, context) => {
        mapped.push(`${context.getBody()} ${(error as Error).message}`);
        return 'retry';
      },
    });
    await flush(30);
    assert.deepEqual(left(sqs), [2, 3]);
    assert.deepEqual(mapped, ['{"id":2} no stock', '{"id":3} The batch handler marked the message as failed']);
    assert.match(logs.warnings.join('\n'), /failed: no stock; retrying it\./);
    await clock.advance(1_000);
    assert.equal(batches.length, 1, 'the backoff is two seconds');
    await clock.advance(1_000);
    await sqs.idle();
    assert.deepEqual(batches, [[1, 2, 3, 4], [2, 3]]);
    assert.deepEqual(left(sqs), []);
    await moduleRef.close();
  });

  it('sends every message to the error mapper when the handler throws, keeping the errors already given', async () => {
    const mapped: string[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      placed(@SqsCtx() ctx: SqsBatchContext): void {
        ctx.fail(ctx.messages[1], new Error('no stock'));
        throw new Error('database down');
      }
    }

    const sqs = filledQueue(3);
    const { moduleRef } = await bootApp([Orders], {
      sqs,
      errorMapper: (error, context) => {
        mapped.push(`${context.getBody()} ${(error as Error).message}`);
        return context.getBody() === '{"id":1}' ? 'delete' : 'retry';
      },
    });
    await flush(30);
    assert.deepEqual(mapped, ['{"id":1} database down', '{"id":2} no stock', '{"id":3} database down']);
    assert.deepEqual(left(sqs), [2, 3]);
    await moduleRef.close();
  });

  it('refuses to mark a message that is not in the batch', async () => {
    const errors: string[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      placed(@SqsCtx() ctx: SqsBatchContext): void {
        const stranger = new SqsContext(ctx.getQueue(), { MessageId: 'other' }, ctx.signal, {
          delete: async () => undefined,
          changeVisibility: async () => undefined,
        });
        for (const message of ['typo', stranger]) {
          assert.throws(() => ctx.fail(message), (error: Error) => errors.push(error.message) > 0);
        }
      }
    }

    const sqs = filledQueue(1);
    const { moduleRef } = await bootApp([Orders], { sqs });
    await sqs.idle();
    assert.deepEqual(errors, [
      'Message typo is not in this batch of "orders".',
      'Message other is not in this batch of "orders".',
    ]);
    await moduleRef.close();
  });

  it('leaves a message the handler deleted itself alone, even when the batch then fails', async () => {
    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      async placed(@SqsCtx() ctx: SqsBatchContext): Promise<void> {
        await ctx.messages[0].delete();
        throw new Error('the rest failed');
      }
    }

    const sqs = filledQueue(3);
    const { moduleRef, logs } = await bootApp([Orders], { sqs });
    await flush(30);
    assert.deepEqual(left(sqs), [2, 3]);
    assert.equal(logs.warnings.filter(warning => /the rest failed; retrying it/.test(warning)).length, 2);
    await moduleRef.close();
  });

  it('tells the handler when SQS refuses to delete one of its messages', async () => {
    const errors: string[] = [];

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      async placed(@SqsCtx() ctx: SqsBatchContext): Promise<void> {
        sqs.deny('DeleteMessageBatch');
        await ctx.messages[0].delete().catch((error: Error) => errors.push(error.message));
        sqs.allow('DeleteMessageBatch');
      }
    }

    const sqs = filledQueue(2);
    const { moduleRef } = await bootApp([Orders], { sqs });
    await flush(30);
    assert.match(errors[0], /^SQS did not delete message /);
    assert.deepEqual(left(sqs), [1], 'the refused message is still there; the other was deleted');
    await moduleRef.close();
  });

  it('releases a batch whose error mapper outlives the shutdown drain', async () => {
    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      placed(): void {
        throw new Error('failed');
      }
    }

    const sqs = filledQueue(2);
    const { moduleRef, clock } = await bootApp([Orders], {
      sqs,
      shutdown: { drainTimeoutMs: 1_000 },
      errorMapper: () => new Promise(() => undefined),
    });
    await flush(30);
    const closing = moduleRef.close();
    await flush();
    await clock.advance(1_000);
    await closing;
    assert.deepEqual(sqs.messages('orders').map(message => message.visible), [true, true]);
  });

  it('runs pipes over the array of payloads', async () => {
    const received: unknown[] = [];

    class ToNumbers implements PipeTransform {
      transform(values: string[]): number[] {
        return values.map(Number);
      }
    }

    @Injectable()
    class Orders {
      @SqsHandler('numbers', { batch: true })
      @UsePipes(new ToNumbers())
      placed(@SqsMessage() numbers: number[]): void {
        received.push(...numbers);
      }
    }

    const sqs = new InMemorySqs({ autoCreateQueues: true });
    sqs.createQueue('numbers');
    sqs.sendMessage('numbers', '"7"');
    sqs.sendMessage('numbers', '"8"');
    const { moduleRef } = await bootApp([Orders], { sqs });
    await sqs.idle();
    assert.deepEqual(received, [7, 8]);
    await moduleRef.close();
  });

  it('redelivers a FIFO group from its first failed message on, in order, and holds no other group', async () => {
    const batches: number[][] = [];

    @Injectable()
    class Ledger {
      @SqsHandler('ledger.fifo', { batch: true })
      entries(@SqsMessage() entries: Order[], @SqsCtx() ctx: SqsBatchContext): void {
        batches.push(entries.map(entry => entry.id));
        if (batches.length === 1) {
          ctx.fail(ctx.messages[entries.findIndex(entry => entry.id === 3)]);
        }
      }
    }

    // Group "odd" holds 1, 3, 5 and 7; group "even" holds 2, 4 and 6.
    const sqs = filledQueue(7, 'ledger.fifo', id => (id % 2 === 1 ? 'odd' : 'even'));
    const { moduleRef, clock } = await bootApp([Ledger], { sqs, ...NO_JITTER });
    await flush(30);
    assert.deepEqual(left(sqs, 'ledger.fifo').sort(), [3, 5, 7], '1 is done; 5 and 7 wait for 3');
    await flush(30);
    assert.equal(batches.length, 1, 'released messages stay behind the failed one');
    await clock.advance(2_000);
    await sqs.idle();
    assert.deepEqual(batches[1], [3, 5, 7]);
    assert.deepEqual(left(sqs, 'ledger.fifo'), []);
    await moduleRef.close();
  });

  it('releases the messages behind a failed FIFO message only once its new visibility is set', async () => {
    const answer = deferred<void>();
    const changes: number[][] = [];

    @Injectable()
    class Ledger {
      @SqsHandler('ledger.fifo', { batch: true })
      entries(@SqsCtx() ctx: SqsBatchContext): void {
        ctx.fail(ctx.messages[0]);
      }
    }

    const sqs = filledQueue(3, 'ledger.fifo', () => 'one');
    const factory = sqs.createDriverFactory();
    sqs.createDriverFactory = () => (...args) => {
      const driver = factory(...args);
      const changeVisibility = driver.changeVisibility.bind(driver);
      return Object.assign(driver, {
        changeVisibility: async (...call: Parameters<typeof changeVisibility>) => {
          changes.push(call[1].map(entry => entry.visibilityTimeout));
          await answer.promise;
          return changeVisibility(...call);
        },
      });
    };
    const { moduleRef } = await bootApp([Ledger], { sqs, ...NO_JITTER });
    await flush(30);
    assert.deepEqual(changes, [[2]], 'released now, 2 and 3 could be delivered before 1');
    answer.resolve();
    await flush(30);
    assert.deepEqual(changes, [[2], [0, 0]]);
    await moduleRef.close();
  });

  it('releases a batch that outlives the shutdown drain, except what the handler deleted', async () => {
    let signal: AbortSignal | undefined;

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true })
      async placed(@SqsCtx() ctx: SqsBatchContext): Promise<void> {
        signal = ctx.signal;
        await ctx.messages[0].delete();
        await new Promise(() => undefined);
      }
    }

    const sqs = filledQueue(3);
    const { moduleRef, clock, logs } = await bootApp([Orders], { sqs, shutdown: { drainTimeoutMs: 1_000 } });
    await flush(30);
    const closing = moduleRef.close();
    await flush();
    await clock.advance(1_000);
    await closing;
    assert.equal(signal?.aborted, true);
    assert.match(logs.warnings.join('\n'), /2 message\(s\) on "orders" were still being handled after 1000 ms/);
    assert.deepEqual(left(sqs), [2, 3]);
    assert.ok(sqs.messages('orders').every(message => message.visible), 'visible at once');
  });
});
