# Samples

Small applications for `@nest-native/sqs`. They run in memory by default, so they need
neither AWS nor Docker. [The docs](https://nest-native.dev/sqs/docs/samples/) cover how to
run them, against an emulator too.

| Sample | Shows |
| --- | --- |
| [`00-showcase`](00-showcase) | The parts together, in four feature modules. An order goes through a guard, a pipe and a request-scoped consumer, then on to a FIFO queue and to a queue consumed in batches. A poison message goes to the dead-letter queue on its first attempt. A global interceptor, the health check and pausing a consumer at runtime are in it too. |
| [`01-producer`](01-producer) | `send` with attributes and a delay, `sendBatch` with any number of messages, a message refused before it leaves, and what `SqsBatchSendError` says when a request fails. |
| [`02-enhancers`](02-enhancers) | A guard, an interceptor, a pipe and an exception filter around one handler; an error mapper that deletes what a retry cannot fix; and a message that keeps failing, retried with a backoff until the redrive policy moves it. |
| [`03-fifo`](03-fifo) | A ledger ordered per account. One account's failed entry holds the entries behind it, and no other account's. A repeated send is dropped by SQS. |
| [`04-batch-partial-failures`](04-batch-partial-failures) | Ten messages in one insert. The refused row is the only message retried, and an insert that fails as a whole deletes nothing. |
| [`05-outbox`](05-outbox) | An order and its message committed in one transaction, published by the official `@nestjs/outbox` relay, and charged once although the message arrives twice. A rolled-back order publishes nothing. |
| [`06-migration-from-ssut`](06-migration-from-ssut) | An `@ssut/nestjs-sqs` application after its port, with the old line in a comment above each new one. |
