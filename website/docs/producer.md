# Producer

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

The [`01-producer`](samples/catalog.md#01-producer) sample covers each of these.
