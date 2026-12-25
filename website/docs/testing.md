# Testing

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

Every [sample](samples/index.md) has a `scripts/smoke.ts` that tests its application this way.
