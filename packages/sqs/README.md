# @nest-native/sqs

Decorator-first NestJS integration for Amazon SQS, built directly on
`@aws-sdk/client-sqs`.

> **Status: `0.1.0` (`0.x`)**. Batch handlers, the handler timeout, the consumer
> registry, the health indicator and the `@nestjs/outbox` transport are not in
> this release; they are planned for `0.2.0`.

```bash
npm i @nest-native/sqs @aws-sdk/client-sqs
```

## The module

```ts
SqsModule.forRoot({
  client: { region: 'eu-west-1' },                  // an SQSClient configuration, or an SQSClient
  clients: { us: { region: 'us-east-1' } },          // named clients: other regions or accounts
  queues: {
    orders: 'orders-prod',                           // a name, resolved with GetQueueUrl (cached)
    audit: { name: 'audit-events', client: 'us' },   // a name on a named client
    partner: { name: 'events', ownerAccountId: '210987654321' }, // cross-account by name
    billing: 'https://sqs.eu-west-1.amazonaws.com/123456789012/billing', // a URL, used as is
  },
  consumerDefaults: { concurrency: 4 },
});
```

`SqsModule.forRootAsync({ imports, inject, useFactory, extraProviders })`
builds the same options from injected configuration, so queue names come from
`ConfigService` and never from `process.env` read while a decorator runs.
`forRoot` and `forRootAsync` are global unless `isGlobal: false`.
`SqsModule.forFeature([Handlers])` registers handler classes in a feature module.

Handlers and the producer name queues by key. A key that is not configured is
taken as a queue name on the default client, so `@SqsHandler('orders')` works
with no `queues` entry at all.

### Emulators

Point the client at the emulator and use queue names:

```ts
SqsModule.forRoot({
  client: {
    endpoint: 'http://localhost:9324',
    region: 'us-east-1',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  },
});
```

With `endpoint` set, the SDK sends every request there, and its "QueueUrl
differs from SQSClient resolved endpoint" warning does not appear. The SDK has
spoken the AWS JSON protocol since `@aws-sdk/client-sqs` 3.446.0, so the
emulator must too: ElasticMQ from 1.4.0, or LocalStack.

ElasticMQ is not AWS. Where the package's tests found it behaving differently
from what AWS documents (ElasticMQ 1.7.1):

- `SendMessageBatch` on a FIFO queue returns no `SequenceNumber` (a single
  `SendMessage` does), so `send()` and `sendBatch()` resolve without one; the
  received message still carries it. Its sequence numbers are small integers,
  where AWS's are large (128-bit) and non-consecutive.
- A receive retried with the same `ReceiveRequestAttemptId` returns the same
  messages with new receipt handles and a higher receive count; AWS returns the
  same receipt handles.
- A FIFO message may carry a per-message `DelaySeconds` of 0; AWS documents
  that a FIFO queue takes no per-message delay (`SqsProducerService` refuses
  one either way).

## Consuming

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

### Parameters

| Decorator | Injects |
| --- | --- |
| `@SqsMessage()` | the body parsed as JSON, or the body text when it is not JSON |
| `@SqsMessage('id')` | one property of an object payload |
| `@SqsAttributes()` / `@SqsAttributes('type')` | the message attributes, decoded, or one of them |
| `@SqsCtx()` | the `SqsContext`: queue, raw message, receive count, `signal`, `delete()`, `changeVisibility()` |
| `@SqsRawMessage()` | the message exactly as SQS returned it (the SDK's `Message`) |

A handler without parameter decorators receives `(payload, context)`.

### Consumer options

| Option | Default | Meaning |
| --- | --- | --- |
| `concurrency` | `1` | messages held at once, from receive to settle; batches, for a [batch handler](#batch-handlers) |
| `maxMessages` | `10` | `MaxNumberOfMessages` per receive (1–10), capped by free slots |
| `waitTimeSeconds` | `20` | the long poll (1–20; short polling is not supported) |
| `receiveTimeoutMs` | `waitTimeSeconds × 1000 + 10 000` | the deadline of a receive; it is aborted and retried after it |
| `visibilityTimeout` | the queue's | a per-receive `VisibilityTimeout`, in seconds |
| `heartbeat` | on | extend held messages' visibility (`{ intervalSeconds, extendBySeconds }`), or `false` |
| `handlerTimeoutMs` | none | how long a handler may run before its message is retried ([below](#handler-timeout)) |

Set them per queue (`queues.<key>`), on `@SqsHandler(queue, options)`, or in
`consumerDefaults`; the queue's configuration wins, then the decorator, then the
defaults.

**The default concurrency is 1**, as `@ssut/nestjs-sqs`'s `batchSize: 1` was:
one message at a time, so one slow message holds the consumer. Raise it when
your handler can run in parallel.

### Errors and retries

Returning deletes the message. An error that no exception filter handled goes
to the error mapper:

```ts
SqsModule.forRoot({
  errorMapper: (error, ctx) => (error instanceof UnknownEventError ? 'delete' : 'retry'),
  retryBackoff: { initialDelaySeconds: 1, maxDelaySeconds: 300, multiplier: 2, jitter: 'equal' },
});
```

- `'retry'` (the default for every error) makes the message visible again after
  a delay that grows with its `ApproximateReceiveCount`: `initialDelaySeconds ×
  multiplier^(count − 1)`, capped, jittered, never below one second, and never
  past the 12 hours SQS allows from the receive. SQS keeps the count, so the
  backoff survives restarts. `retryBackoff: false` leaves the visibility alone:
  the message returns when its visibility timeout expires.
- `'delete'` drops the message.
- A mapper that throws, or answers anything else, retries.

A message that keeps failing reaches the queue's **dead-letter queue** through
its redrive policy, after `maxReceiveCount` receives: SQS moves it atomically,
and DLQ redrive can return it to its source. Configure one for every consumed
queue.

#### Dead-letter now

When a failure is certain, an exception filter can move the message at once:

```ts
@Catch(PoisonMessageError)
@Injectable()
export class DeadLetterFilter implements ExceptionFilter {
  constructor(private readonly producer: SqsProducerService) {}

  async catch(_error: PoisonMessageError, host: ArgumentsHost): Promise<void> {
    const ctx = host.switchToRpc().getContext<SqsContext>();
    await this.producer.send('orders-dlq', toDeadLetterMessage(ctx));
  }
}
```

The filter is awaited before the message is settled, and it handled the error,
so the message is deleted after the copy is sent. `toDeadLetterMessage` keeps
the body byte for byte and the message attributes. A copy sent this way records
no source queue: to redrive it, name the destination.

#### Manual control

`ctx.delete()` deletes the message now (the transport then does not delete it
again, and an error thrown afterwards cannot retry it). `ctx.changeVisibility(s)`
changes its visibility, counted from now, and stops the heartbeat for that
message: its visibility is the handler's to keep from then on.

### Handler timeout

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
[consumer's status](#consumers-at-runtime). Nothing it does later through `ctx`
touches the message.

### Batch handlers

With `batch: true` a handler takes every message of one receive, up to
`maxMessages`, in one call:

```ts
@SqsHandler('orders', { batch: true })
async placed(@SqsMessage() orders: OrderPlaced[], @SqsCtx() ctx: SqsBatchContext) {
  const rejected = await this.orders.insertMany(orders, { signal: ctx.signal });
  for (const { index, reason } of rejected) {
    ctx.fail(ctx.messages[index], reason);
  }
}
```

- Returning deletes every message except the ones marked with `ctx.fail()`. The
  value it returns means nothing.
- `ctx.fail(message, error?)` takes an element of `ctx.messages`, which are in
  the order of the payloads, or a message id. The error mapper decides about
  that message, and by default it is retried after its backoff.
- Throwing, or running out of time, deletes nothing: each message goes to the
  error mapper on its own, with its own receive count.
- `@SqsMessage()`, `@SqsAttributes()` and `@SqsRawMessage()` inject arrays.
  Guards, interceptors, pipes and filters run once per batch, and a filter that
  handles the error counts as a return. A pipe that rejects one payload rejects
  the batch, so validate each payload in the handler when one bad message must
  not hold the others.
- `concurrency` counts batches. SQS returns what it has at once, so a batch is
  often smaller than `maxMessages`.
- On a FIFO queue, process each group in order and skip the rest of a group once
  one of its messages failed. The messages after a retried one in its group are
  delivered again after it, processed or not.

### FIFO queues

A queue whose name ends in `.fifo` is consumed in order within each message
group (`MessageGroupId`):

- the messages of one group run one at a time, in the order SQS returned them:
  a message starts once the one before it finished and was deleted;
- different groups run at the same time, up to `concurrency`;
- a message waiting behind an earlier one of its group still holds one of the
  `concurrency` slots, from receive to settle. SQS returns as many messages of
  one group as it can, so when one group dominates the queue, raise
  `concurrency` to give the others room.

A failure holds its group. On `'retry'`, the failed message gets its backoff
first, then the messages held behind it are released (visibility 0): SQS keeps
the group locked while the failed message is invisible, then redelivers it
before them. With `retryBackoff: false`, the failed message keeps its
visibility, and the ones behind it are released all the same. On `'delete'`,
the next message runs. A delete SQS refuses holds the group like a retry: the
message is still in the queue, so the ones behind it are released and it is
redelivered first. Other groups are not held either way. A redrive policy
moves a message that keeps failing out of its group after `maxReceiveCount`
receives, and the group goes on without it.

Producing to a FIFO queue takes a `groupId`, and a `deduplicationId` unless the
queue has content-based deduplication (see [Producing](#producing)).

### Visibility heartbeat

While a consumer holds a message — running its handler, or waiting behind an
earlier message of its FIFO group — the heartbeat extends its visibility, so
the message does not reappear to other consumers in the middle of its
processing:

```ts
SqsModule.forRoot({
  consumerDefaults: { heartbeat: { intervalSeconds: 15, extendBySeconds: 60 } },
});
```

- Every `intervalSeconds` (default: half the visibility timeout, at least 1)
  each held message gets a new visibility of `extendBySeconds` (default: the
  visibility timeout), in `ChangeMessageVisibilityBatch` calls. The first
  extension comes one interval after the receive, so a short handler costs no
  call.
- No extension passes the 12 hours SQS allows a message to stay invisible after
  a receive: the extension that reaches that limit is the last, with a warning.
- It is on by default, and needs the visibility timeout: when the queue's
  attributes cannot be read and `visibilityTimeout` is not set, it is off, with
  one warning; a visibility timeout of 0 or 1 second leaves no room for it
  either. `heartbeat: false` turns it off.

### Shutdown

Call `app.enableShutdownHooks()`. In `beforeApplicationShutdown`, each consumer
stops receiving — waiting for the long poll in flight, at most its deadline,
and releasing what it returned with visibility 0 — releases the FIFO messages
waiting behind an earlier one of their group, then drains the messages in
flight, for at most `shutdown.drainTimeoutMs` (20 s), releases whatever is still
running (its `ctx.signal` aborts), and sends every pending delete. NestJS
finishes this phase in every module before any `onApplicationShutdown` runs, so
release the resources your handlers use there, not in `onModuleDestroy`.
`shutdown.abortReceive: true` aborts the long poll instead of waiting for it.

### Consumers at runtime

`SqsConsumerRegistry` stops, starts and inspects consumers from code, for
instance to pause one while a service it needs is down:

```ts
constructor(private readonly consumers: SqsConsumerRegistry) {}

const orders = this.consumers.get('orders');
await orders.stop();   // drains, as shutdown does
await orders.start();
orders.status();       // { state: 'running', concurrency: 5, held: 2, inFlight: 2, … }
```

`stopAll()`, `startAll()` and `getAll()` cover every consumer. `stop()` waits for
the handlers in flight, so do not await it inside one of them. The status holds
`state`, `concurrency`, `saturated` (every slot is taken), `held`, `inFlight`,
`abandoned`, `lastReceiveAt`, `consecutiveReceiveFailures`, `lastReceiveError`
and `stalled`.

## Health check

`SqsHealthIndicator` answers whether the queues respond and the consumers
receive, in the shape `@nestjs/terminus` expects. The package does not depend on
terminus:

```ts
@Get('health')
@HealthCheck()
check() {
  return this.health.check([() => this.sqs.isHealthy('sqs', { queues: ['invoices'] })]);
}
```

It asks SQS for the attributes of every consumed queue, and of the ones in
`queues`, which is where you name the queues you only send to. An answer proves
that SQS is reachable, the queue exists and the credentials work. It is `down`
when:

- a queue does not answer within `timeoutMs` (5 s), or answers with an error;
- a consumer's last three receives failed, or one is stuck past its deadline;
- there is nothing to check: no handler, and no `queues`.

A busy consumer is not `down`, and neither is one you stopped. The result holds
each queue's approximate message counts and its consumer's status.

## Producing

```ts
await producer.send('orders', { body: order, attributes: { type: 'OrderPlaced', version: 2 } });
await producer.send('ledger.fifo', { body: entry, groupId: entry.accountId, deduplicationId: entry.id });
const results = await producer.sendBatch('orders', orders.map(body => ({ body })));
```

- A string body is sent as is; anything else as JSON. Bytes are refused (encode
  them first).
- Every message is checked before it is sent — the body's characters, the size
  (body plus attributes, 1 MiB by default, `producer.maxMessageBytes`), at most
  10 attributes, valid attribute names, `groupId` on FIFO queues,
  `deduplicationId` on FIFO only, `delaySeconds` 0–900 on standard queues only —
  and refused with a `SqsMessageValidationError` that names the rule.
- `groupId` on a standard queue opts the message into fair queueing; the
  producer never sets one for you.
- `sendBatch()` splits into requests of at most 10 messages and 1 MiB, sent one
  at a time, and resolves with every result in order. When not every message was
  accepted it rejects with a `SqsBatchSendError` listing each message by index:
  `successful`, `failed` (refused), `uncertain` (its request failed) and
  `notAttempted`. On a FIFO queue the batch stops at the first refusal, so no
  message overtakes an earlier one.
- `send()` rejects with a `SqsSendError` carrying SQS's code when SQS refuses
  the message.

`@InjectSqsClient()` injects the default `SQSClient` (`SqsClients.get(name)` the
named ones) for anything else: `PurgeQueue`, queue attributes,
`StartMessageMoveTask`.

## Transactional outbox

`@nest-native/sqs/outbox` is a transport for the official
[`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox) `^1.0.0`, which
stores messages in the transaction that writes your data and publishes them
afterwards:

```ts
import { OutboxModule } from '@nestjs/outbox';
import { SqsOutboxTransport } from '@nest-native/sqs/outbox';

@Module({
  imports: [
    SqsModule.forRoot({ queues: { orders: 'orders.fifo' } }),
    OutboxModule.forRoot({
      transports: { sqs: SqsOutboxTransport({ queue: message => message.topic }) },
    }),
  ],
})
export class AppModule {}
```

- **`queue`** is a logical queue, or a function of the message. The default is
  the message's topic.
- **The body is the outbox's envelope**: `{ id, topic, key, headers, createdAt,
  payload }`. `attributes: message => ({ … })` adds SQS attributes, 10 at most.
- **On a FIFO queue** the message's key is the `groupId`, so the order the outbox
  keeps per key goes on in SQS. A message without a key gets a group of its own.
  A key SQS would refuse is replaced by its SHA-256. The message's id is the
  `deduplicationId`, so SQS drops what the relay publishes again within 5
  minutes.
- **On a standard queue**, `fairQueues: true` sends the key as the `groupId`,
  which opts into SQS fair queues.
- **A message SQS can never accept** (too large, or with characters it refuses)
  is dead-lettered at once. Every other failure is retried by the relay.

Delivery is at least once, so deduplicate by the envelope's id where you consume:

```ts
constructor(private readonly inbox: OutboxInbox) {}

@SqsHandler('orders')
async placed(@SqsMessage() { id, payload }: OutboxEnvelope<OrderPlaced>, @SqsCtx() ctx: SqsContext) {
  await this.inbox.process('billing', id, () => this.bill(payload), { signal: ctx.signal });
}
```

This entry point needs Node.js 22.12 or newer, because `@nestjs/outbox` is
ESM-only. If you register `SqsModule` with `isGlobal: false`, pass it in
`OutboxModule`'s `imports`.

## Testing

```ts
const moduleRef = await Test.createTestingModule({
  imports: [SqsTestModule.forRoot({ queues: { orders: 'orders' } })],
  providers: [OrdersConsumer, OrdersService],
}).compile();
await moduleRef.init();

const sqs = moduleRef.get(InMemorySqs);
sqs.sendMessage('orders', JSON.stringify({ id: 1 }));
await sqs.idle();                          // every polled queue: nothing visible, nothing in flight
await (sqs.clock as VirtualClock).advance(2_000); // let a retry's visibility expire
```

`InMemorySqs` keeps SQS's semantics — visibility timeouts, a new receipt handle
per receive (an older one deletes nothing), receive counts, redrive to a
dead-letter queue, long polling, the 12-hour budget — and refuses every argument
SQS refuses, with SQS's error code. It runs on a `VirtualClock`, so a test moves
time instead of sleeping.

FIFO queues keep each group in order and locked while an earlier message of it
is in flight, deduplicate sends for 5 minutes (by `deduplicationId`, or by the
body's SHA-256 with `ContentBasedDeduplication`), and number every message.
`SqsTestModule` creates a `.fifo` name as a FIFO queue; for other attributes,
create the queue yourself and pass the instance:

```ts
const sqs = new InMemorySqs();
sqs.createQueue('ledger.fifo', { FifoQueue: 'true', ContentBasedDeduplication: 'true' });
// SqsTestModule.forRoot({ sqs, queues: { ledger: 'ledger.fifo' } })
sqs.sendMessage('ledger.fifo', JSON.stringify(entry), { groupId: entry.accountId });
```

`idle()` counts a heartbeat's extension as a new visibility, like any other: a
test that moves the clock while a handler runs should wait for that handler.

## IAM

- Consumer: `sqs:ReceiveMessage`, `sqs:DeleteMessage`,
  `sqs:ChangeMessageVisibility`, `sqs:GetQueueUrl` (queue names), and
  `sqs:GetQueueAttributes` for the bootstrap read (optional: without it, the
  consumer warns and uses its `visibilityTimeout` option).
- Health check: `sqs:GetQueueAttributes` on every queue it checks.
- Producer: `sqs:SendMessage`, `sqs:GetQueueUrl`.
- Queues encrypted with a customer key: `kms:Decrypt`, and
  `kms:GenerateDataKey` for producers.

The batch operations need no permission of their own.

## Migrating from @ssut/nestjs-sqs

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

## License

MIT © 2026 Rodrigo Nogueira.
