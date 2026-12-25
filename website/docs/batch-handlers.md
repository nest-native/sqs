# Batch Handlers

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

The [`04-batch-partial-failures`](samples/catalog.md#04-batch-partial-failures) sample runs this.
