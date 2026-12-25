# Transactional Outbox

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

If you register `SqsModule` with `isGlobal: false`, pass it in `OutboxModule`'s
`imports`.

The [`05-outbox`](samples/catalog.md#05-outbox) sample runs the whole flow, a redelivery and a
rollback included.
