import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Injectable } from '@nestjs/common';
import { SqsBatchContext } from '../sqs-batch-context';
import { SqsConsumerRegistry } from '../sqs-consumer-registry';
import { SqsContext } from '../sqs-context';
import { SqsHandler } from '../sqs-handler.decorator';
import { SqsHandlerTimeoutError } from '../sqs-handler-run';
import { SqsCtx, SqsMessage } from '../sqs-params.decorators';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { bootApp } from './app';
import { deferred, flush } from './helpers';

const BACKOFF = { retryBackoff: { initialDelaySeconds: 60, jitter: 'none' as const } };

describe('handlerTimeoutMs', () => {
  it('gives up on a handler that runs too long: aborts its signal, retries the message, and goes on', async () => {
    const stuck = deferred<void>();
    const handled: string[] = [];
    const errors: unknown[] = [];
    let context: SqsContext | undefined;

    @Injectable()
    class Orders {
      @SqsHandler('orders', { handlerTimeoutMs: 5_000 })
      async placed(@SqsMessage() order: string, @SqsCtx() ctx: SqsContext): Promise<void> {
        if (order === 'slow') {
          context = ctx;
          await stuck.promise;
        }
        handled.push(order);
      }
    }

    const sqs = new InMemorySqs({ autoCreateQueues: true });
    sqs.createQueue('orders', { VisibilityTimeout: '30' });
    const { moduleRef, clock, logs } = await bootApp([Orders], {
      sqs,
      ...BACKOFF,
      errorMapper: error => {
        errors.push(error);
        return 'retry';
      },
    });
    const consumer = moduleRef.get(SqsConsumerRegistry).get('orders');
    sqs.sendMessage('orders', 'slow');
    await flush(30);
    sqs.sendMessage('orders', 'next');
    await clock.advance(4_999);
    assert.deepEqual(handled, [], 'one slot, still taken');
    assert.equal(context?.signal.aborted, false);
    assert.equal(consumer.status().saturated, true);

    await clock.advance(1);
    await flush(30);
    assert.deepEqual(handled, ['next']);
    assert.ok(errors[0] instanceof SqsHandlerTimeoutError);
    assert.equal((errors[0] as SqsHandlerTimeoutError).timeoutMs, 5_000);
    assert.equal(context?.signal.reason, errors[0]);
    assert.match(logs.warnings.join('\n'), /failed: The handler did not finish within 5000 ms; retrying it\./);
    assert.equal(consumer.status().abandoned, 1);

    // What the abandoned handler does from here on changes nothing.
    await context?.changeVisibility(0);
    await context?.delete();
    stuck.resolve();
    await flush(30);
    assert.deepEqual(handled, ['next', 'slow']);
    assert.equal(consumer.status().abandoned, 0);
    await clock.advance(59_999);
    assert.equal(sqs.messages('orders')[0].visible, false, 'the backoff stands');
    await clock.advance(1);
    await sqs.idle();
    assert.deepEqual(handled, ['next', 'slow', 'slow']);
    assert.deepEqual(sqs.messages('orders'), []);
    await moduleRef.close();
  });

  it('leaves a handler that finishes in time alone', async () => {
    const work = deferred<void>();
    let signal: AbortSignal | undefined;

    @Injectable()
    class Orders {
      @SqsHandler('orders')
      async placed(@SqsCtx() ctx: SqsContext): Promise<void> {
        signal = ctx.signal;
        await work.promise;
      }
    }

    const { moduleRef, sqs, clock, logs } = await bootApp([Orders], { consumerDefaults: { handlerTimeoutMs: 5_000 } });
    sqs.sendMessage('orders', 'one');
    await flush(30);
    await clock.advance(4_000);
    work.resolve();
    await sqs.idle();
    await clock.advance(5_000);
    assert.equal(signal?.aborted, false);
    assert.deepEqual(sqs.messages('orders'), []);
    assert.doesNotMatch(logs.warnings.join('\n'), /did not finish/);
    await moduleRef.close();
  });

  it('times a whole batch, and retries it', async () => {
    let batch: SqsBatchContext | undefined;
    let calls = 0;

    @Injectable()
    class Orders {
      @SqsHandler('orders', { batch: true, handlerTimeoutMs: 1_000 })
      async placed(@SqsCtx() ctx: SqsBatchContext): Promise<void> {
        batch = ctx;
        calls += 1;
        await new Promise(() => undefined);
      }
    }

    const sqs = new InMemorySqs({ autoCreateQueues: true });
    sqs.createQueue('orders');
    sqs.sendMessage('orders', 'a');
    sqs.sendMessage('orders', 'b');
    const { moduleRef, clock } = await bootApp([Orders], { sqs, ...BACKOFF });
    await flush(30);
    await clock.advance(1_000);
    await flush(30);
    assert.equal(batch?.signal.aborted, true);
    const visible = () => sqs.messages('orders').map(message => message.visible);
    await clock.advance(59_999);
    assert.deepEqual([visible(), calls], [[false, false], 1]);
    await clock.advance(1);
    await flush(30);
    assert.equal(calls, 2);
    await clock.advance(1_000);
    await moduleRef.close();
  });

  it('refuses a timeout that is not a number of milliseconds within 12 hours', async () => {
    for (const handlerTimeoutMs of [0, 1.5, 43_200_001]) {
      @Injectable()
      class Orders {
        @SqsHandler('orders', { handlerTimeoutMs })
        placed(): void {}
      }
      await assert.rejects(
        bootApp([Orders]),
        /Invalid consumer options for Orders\.placed: handlerTimeoutMs must be an integer from 1 to 43200000/,
      );
    }
  });
});
