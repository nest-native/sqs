# FIFO Queues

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
queue has content-based deduplication (see [Producing](producer.md)).

The [`03-fifo`](samples/catalog.md#03-fifo) sample shows a failure holding its group while the others go on.
