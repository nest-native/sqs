# Introduction

`@nest-native/sqs` consumes and produces Amazon SQS messages the Nest way: a
`@SqsHandler` method per queue, constructor injection, and guards, interceptors,
pipes and exception filters around every message. It drives
[`@aws-sdk/client-sqs`](https://www.npmjs.com/package/@aws-sdk/client-sqs)
directly, with no other SQS library in between.

It is a community package, not affiliated with NestJS or AWS.

## What it does

- **[Consumers](consumers.md).** Handlers are discovered on any provider or
  controller. Returning deletes the message.
- **[Errors and retries](errors-and-retries.md).** A failed message is retried
  after a delay that grows with the number of times SQS delivered it. The queue's
  redrive policy moves one that keeps failing to its dead-letter queue.
- **[FIFO queues](fifo-queues.md).** Each message group runs one message at a
  time, in order, while different groups run side by side.
- **[Batch handlers](batch-handlers.md).** One call per receive, and only the
  messages you mark are retried.
- **[Visibility heartbeat](visibility-heartbeat.md).** A message does not
  reappear while its handler is still running.
- **[Graceful shutdown](graceful-shutdown.md).** In-flight work drains, and what
  was not started goes back to the queue at once.
- **[Operations](operations.md).** A health check that asks SQS, and a registry
  to stop, start and inspect consumers.
- **[Producer](producer.md).** Messages are checked against SQS's rules before
  they are sent, and batches of any size are split for you.
- **[Transactional outbox](outbox.md).** A transport for the official
  `@nestjs/outbox`.
- **[Testing](testing.md).** An in-memory SQS on a virtual clock, so a test moves
  time instead of sleeping.

## What it leaves to you

- **Creating queues.** Queues, redrive policies and permissions belong to your
  infrastructure code. The package reads a queue's attributes and never changes
  them.
- **Deduplicating.** SQS delivers at least once, so a handler can see a message
  twice. Make handlers idempotent, or use an inbox such as `OutboxInbox`.
- **Validating payloads.** Use `ValidationPipe` with class-validator, a Zod
  schema, or any pipe.

Continue with the [Quick Start](quick-start.md), or with the
[Migration Guide](migration.md) if you come from `@ssut/nestjs-sqs`.
