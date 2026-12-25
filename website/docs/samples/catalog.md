# Sample Catalog

## `00-showcase`

The parts together, in four feature modules. An order goes through a guard, a
pipe and a request-scoped consumer, then on to a FIFO queue and to a queue
consumed in batches. A poison message goes to the dead-letter queue on its first
attempt. A global interceptor, the health check and pausing a consumer at
runtime are in it too.

[Source](https://github.com/nest-native/sqs/tree/main/sample/00-showcase). Related: [Consumers](../consumers.md), [Errors and Retries](../errors-and-retries.md), [Operations](../operations.md).

## `01-producer`

`send` with attributes and a delay, `sendBatch` with any number of messages, a
message refused before it leaves, and what `SqsBatchSendError` says when a
request fails.

[Source](https://github.com/nest-native/sqs/tree/main/sample/01-producer). Related: [Producer](../producer.md).

## `02-enhancers`

A guard, an interceptor, a pipe and an exception filter around one handler; an
error mapper that deletes what a retry cannot fix; and a message that keeps
failing, retried with a backoff until the redrive policy moves it.

[Source](https://github.com/nest-native/sqs/tree/main/sample/02-enhancers). Related: [Consumers](../consumers.md), [Errors and Retries](../errors-and-retries.md).

## `03-fifo`

A ledger ordered per account. One account's failed entry holds the entries
behind it, and no other account's. A repeated send is dropped by SQS.

[Source](https://github.com/nest-native/sqs/tree/main/sample/03-fifo). Related: [FIFO Queues](../fifo-queues.md).

## `04-batch-partial-failures`

Ten messages in one insert. The refused row is the only message retried, and an
insert that fails as a whole deletes nothing.

[Source](https://github.com/nest-native/sqs/tree/main/sample/04-batch-partial-failures). Related: [Batch Handlers](../batch-handlers.md).

## `05-outbox`

An order and its message committed in one transaction, published by the official
`@nestjs/outbox` relay, and charged once although the message arrives twice. A
rolled-back order publishes nothing.

[Source](https://github.com/nest-native/sqs/tree/main/sample/05-outbox). Related: [Transactional Outbox](../outbox.md).

## `06-migration-from-ssut`

An `@ssut/nestjs-sqs` application after its port, with the old line in a comment
above each new one.

[Source](https://github.com/nest-native/sqs/tree/main/sample/06-migration-from-ssut). Related: [Migration Guide](../migration.md).
