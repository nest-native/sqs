# Consumers

```ts
@Injectable()
export class OrdersConsumer {
  constructor(private readonly orders: OrdersService) {}

  @SqsHandler('orders')
  @UseInterceptors(TracingInterceptor)
  async placed(@SqsMessage(new ValidationPipe()) order: OrderDto, @SqsCtx() ctx: SqsContext) {
    await this.orders.apply(order, { signal: ctx.signal });
  }
}
```

- Handlers are discovered on any provider or controller. `@SqsConsumer(queue)`
  on the class sets a default queue for its handlers.
- A queue has exactly one handler: SQS delivers each message to one receiver.
  For more throughput, raise `concurrency`.
- Every message runs through guards, interceptors, pipes and exception filters,
  global ones included, under the `'rpc'` execution-context type.
  Request-scoped handlers get a fresh instance per message, and the method is
  looked up on the instance at dispatch time, so wrappers applied after startup
  take effect.
- Consumers start in `onApplicationBootstrap`. Before they do, each queue is
  resolved and read with one `GetQueueAttributes` (`VisibilityTimeout`,
  `RedrivePolicy`): a missing queue fails the bootstrap, naming the handler, and
  a queue without a `RedrivePolicy` gets a warning.

## Parameters

| Decorator | Injects |
| --- | --- |
| `@SqsMessage()` | the body parsed as JSON, or the body text when it is not JSON |
| `@SqsMessage('id')` | one property of an object payload |
| `@SqsAttributes()` / `@SqsAttributes('type')` | the message attributes, decoded, or one of them |
| `@SqsCtx()` | the `SqsContext`: queue, raw message, receive count, `signal`, `delete()`, `changeVisibility()` |
| `@SqsRawMessage()` | the message exactly as SQS returned it (the SDK's `Message`) |

A handler without parameter decorators receives `(payload, context)`.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `concurrency` | `1` | messages held at once, from receive to settle; batches, for a [batch handler](batch-handlers.md) |
| `maxMessages` | `10` | `MaxNumberOfMessages` per receive (1–10), capped by free slots |
| `waitTimeSeconds` | `20` | the long poll (1–20; short polling is not supported) |
| `receiveTimeoutMs` | `waitTimeSeconds × 1000 + 10 000` | the deadline of a receive; it is aborted and retried after it |
| `visibilityTimeout` | the queue's | a per-receive `VisibilityTimeout`, in seconds |
| `heartbeat` | on | extend held messages' visibility (`{ intervalSeconds, extendBySeconds }`), or `false` |
| `handlerTimeoutMs` | none | how long a handler may run before its message is retried ([below](consumers.md#handler-timeout)) |

Set them per queue (`queues.<key>`), on `@SqsHandler(queue, options)`, or in
`consumerDefaults`; the queue's configuration wins, then the decorator, then the
defaults.

**The default concurrency is 1**, as `@ssut/nestjs-sqs`'s `batchSize: 1` was:
one message at a time, so one slow message holds the consumer. Raise it when
your handler can run in parallel.

## Handler timeout

A handler that never returns holds its slot, and the heartbeat its message, for
up to 12 hours. Give it a deadline, and pass `ctx.signal` to the I/O it does:

```ts
@SqsHandler('orders', { handlerTimeoutMs: 30_000 })
async placed(@SqsMessage() order: OrderPlaced, @SqsCtx() ctx: SqsContext) {
  await fetch(this.url, { method: 'POST', body: JSON.stringify(order), signal: ctx.signal });
}
```

When the time runs out, `ctx.signal` aborts and the message goes to the error
mapper with an `SqsHandlerTimeoutError`: by default it is retried after its
backoff, and the consumer goes on. The deadline covers the guards, interceptors
and pipes too. Exception filters do not see it, since they run inside the
handler's pipeline.

Nothing can stop a running promise. A handler that ignores the signal keeps
running, next to its own retry, and counts as `abandoned` in the
[consumer's status](operations.md). Nothing it does later through `ctx`
touches the message.
