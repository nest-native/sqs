# Migrating from @ssut/nestjs-sqs

Most applications change three things: the module's options, the decorator's
name, and `@SqsRawMessage()` on the handler's parameter. Handler bodies stay as
they are. The [`06-migration-from-ssut`](samples/catalog.md#06-migration-from-ssut)
sample is an application ported this way.

## The module

```ts
// before
SqsModule.register({
  consumers: [{ name: 'orders', queueUrl, region: 'eu-west-1', batchSize: 5 }],
  producers: [{ name: 'orders', queueUrl, region: 'eu-west-1' }],
});

// after: one entry per queue, for both sides
SqsModule.forRoot({
  client: { region: 'eu-west-1' },
  queues: { orders: { url: queueUrl, concurrency: 5 } },
});
```

## The handler

```ts
// before
@SqsMessageHandler('orders', false)
async handleMessage(message: Message) {}

// after
@SqsHandler('orders')
async handleMessage(@SqsRawMessage() message: Message) {}
```

A handler written for the package takes the parsed body with `@SqsMessage()`
instead.

## Batch handlers

A batch handler no longer returns the messages to acknowledge. It marks the ones
to retry, and the rest are deleted when it returns. **Port this one with care:**
the returned value is not read, so a handler that keeps returning a partial list
would have every message deleted.

```ts
// before
@SqsMessageHandler('orders', true)
async handleBatch(messages: Message[]) {
  return messages.filter(message => this.process(message));
}

// after
@SqsHandler('orders', { batch: true })
async handleBatch(@SqsCtx() ctx: SqsBatchContext) {
  for (const message of ctx.messages) {
    if (!this.process(message.getMessage())) {
      ctx.fail(message);
    }
  }
}
```

## Everything else

| `@ssut/nestjs-sqs` 3.0.1 | `@nest-native/sqs` |
| --- | --- |
| `SqsModule.register({ consumers, producers })` | `SqsModule.forRoot({ client, queues })` |
| `registerAsync({ useFactory, inject, imports })` | `forRootAsync({ useFactory, inject, imports, extraProviders })` |
| consumer `{ name, queueUrl }` / producer `{ name, queueUrl }` | `queues: { [name]: { url } }`, shared by both sides; producers need no registration |
| `region`, `sqs: new SQSClient()` | `client: { region }` or `client: existingClient` |
| `batchSize` | `concurrency` (and `maxMessages`); the default stays 1 |
| `waitTimeSeconds`, `visibilityTimeout` | the same names |
| `handleMessageTimeout` | `handlerTimeoutMs` |
| `@SqsMessageHandler(name, true)` | `@SqsHandler(name, { batch: true })`; mark the messages to retry with `ctx.fail()`, the returned value is not read |
| `terminateVisibilityTimeout` | `retryBackoff` |
| `heartbeatInterval` | `heartbeat: { intervalSeconds }`; on by default, within the 12-hour budget |
| `suppressFifoWarning` | not needed: FIFO queues are consumed in order per message group |
| `messageAttributeNames`, `attributeNames` | every attribute is always requested |
| `pollingCompleteWaitTimeMs`, `stopOptions` | `shutdown.drainTimeoutMs`, `shutdown.abortReceive` |
| `@SqsMessageHandler(name)` | `@SqsHandler(name)` |
| `handle(message: Message)` | `handle(@SqsRawMessage() message: Message)` |
| a handler that returns deletes, `undefined` included | the same |
| `@SqsConsumerEventHandler(name, 'processing_error')` | the error mapper, an exception filter, or a global filter; failures are logged through Nest's `Logger` |
| `@SqsConsumerEventHandler(name, 'error')` | receive and settle failures are logged through Nest's `Logger` |
| `SqsService.send(name, message)` | `SqsProducerService.send(queue, message)`; no `id` needed |
| `SqsService.purgeQueue` / `getQueueAttributes` | `@InjectSqsClient()` and the SDK command |
| `options.logger` | `app.useLogger()` |

## What behaves differently

- **A failed message is retried after a backoff**, 1 second doubling to 5 minutes,
  instead of when its visibility timeout expires. `retryBackoff: false` keeps the
  old behaviour.
- **The visibility heartbeat is on.** `heartbeat: false` turns it off.
- **A missing queue fails the bootstrap**, naming the handler.
- **Shutdown drains.** Call `app.enableShutdownHooks()` for it to run on `SIGTERM`.
