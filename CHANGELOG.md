# Changelog

All notable user-facing changes to `@nest-native/sqs` are tracked here.

This project follows semantic versioning for the published package. Sample,
documentation, and CI-only changes may remain in `Unreleased` until the next
package release is useful for users.

## Unreleased

## 0.2.1 - 2026-12-25

- **A documentation site**, [nest-native.dev/sqs](https://nest-native.dev/sqs/),
  and seven samples that run in memory. The reference text of the package README
  moved to the site.
- **The `@aws-sdk/client-sqs` peer range is `^3.600.0` again**, as the README
  says. 0.1.0 and 0.2.0 were published asking for `^3.1193.0`, so installing them
  next to an older SDK failed with a peer conflict or added a second copy. The
  code always ran on 3.600.0, which CI tests.

## 0.2.0 - 2026-12-25

- **Node.js 22.12 or newer is required**, up from 22.0. NestJS 12 and
  `@nestjs/outbox` already needed it: both are ESM-only, and older 22.x releases
  cannot `require()` them.
- **Batch handlers.** `@SqsHandler(queue, { batch: true })` takes every message
  of one receive in one call. Returning deletes them, except the ones marked with
  `ctx.fail(message, error?)`; an error or a timeout sends each message to the
  error mapper on its own. On a FIFO queue, a retried message brings the later
  ones of its group back after it.
- **`handlerTimeoutMs`.** A handler that runs longer has its `ctx.signal` aborted
  and its message sent to the error mapper with an `SqsHandlerTimeoutError`, and
  the consumer goes on. There is no timeout by default, as before.
- **`SqsConsumerRegistry`** stops, starts and inspects each consumer from code.
- **`SqsHealthIndicator`** checks the consumed queues, and any others you name,
  with a round trip to SQS, and reports each consumer's status. It fits
  `@nestjs/terminus` without depending on it.
- **`@nest-native/sqs/outbox`**: `SqsOutboxTransport` publishes the messages of
  the official `@nestjs/outbox` (`^1.0.0`, an optional peer) to SQS, in order per
  key and deduplicated on FIFO queues.
- `ctx.changeVisibility()` called by a handler the shutdown drain had already
  given up on no longer changes the message it released.

## 0.1.0 - 2026-12-24

First release. Not in it yet, and planned for 0.2.0: batch handlers with partial
failures, a handler timeout, the consumer registry (start, stop and status from
code), the health indicator, and the `@nestjs/outbox` transport.

- **The module.** `SqsModule.forRoot()`, `forRootAsync()` and `forFeature()`,
  with logical queues (a name resolved with `GetQueueUrl` and cached, a URL, a
  cross-account name) and named clients for other regions or accounts. The
  package drives `@aws-sdk/client-sqs` directly through a driver seam and keeps
  `"dependencies": {}`.
- **Consumers.** `@SqsHandler` on any provider or controller (with an optional
  `@SqsConsumer` default queue) runs each message through the full Nest
  enhancer pipeline, with `@SqsMessage()`, `@SqsAttributes()`, `@SqsCtx()` and
  `@SqsRawMessage()`. A receive never asks for more messages than the consumer
  has free slots (`concurrency`, default 1), and every long poll runs under a
  deadline; a failed receive backs off from 1 s to 30 s.
- **Acknowledgement.** Returning deletes the message; an error goes to the
  `errorMapper` (`'retry'` by default, or `'delete'`). A retry makes the message
  visible again after a backoff that grows with `ApproximateReceiveCount`, never
  below one second and within the 12-hour budget. `ctx.delete()` and
  `ctx.changeVisibility()` give manual control.
- **FIFO queues.** A handler on a `.fifo` queue runs each message group one
  message at a time, in receive order — a message starts once the one before
  it was deleted — while different groups run concurrently, up to
  `concurrency`. A message waiting behind its group keeps its slot. A `'retry'`
  sets the failed message's backoff first, then releases the messages held
  behind it (visibility 0), so SQS redelivers the failed message before them;
  other groups go on meanwhile. A delete SQS refuses releases them the same
  way, since the message is still in the queue.
- **Visibility heartbeat.** On by default, for standard and FIFO queues: every
  message the consumer holds, running or waiting behind its group, is extended
  by the visibility timeout every half of it (`heartbeat: { intervalSeconds,
  extendBySeconds }`), never past the 12 hours SQS allows from the receive (the
  last extension warns). It is off, with one warning, when the visibility
  timeout is unknown; `heartbeat: false` turns it off, and
  `ctx.changeVisibility()` stops it for its message.
- **Bootstrap check.** One `GetQueueAttributes` per consumed queue reads
  `VisibilityTimeout` and `RedrivePolicy`: a missing queue fails the bootstrap,
  a queue without a dead-letter queue is warned about, and a denied read falls
  back to the consumer's `visibilityTimeout` option.
- **Graceful shutdown** in `beforeApplicationShutdown`: stop receiving (waiting
  for the long poll and releasing what it returned), release the FIFO messages
  waiting behind their group, drain for up to `drainTimeoutMs`, release what is
  still running, flush every pending delete.
- **Producer.** `SqsProducerService.send()` and `sendBatch()` (split into
  requests of at most 10 messages and 1 MiB, with per-message results), with
  client-side validation of every rule SQS enforces.
- **Dead letters.** The redrive policy is the dead-letter mechanism;
  `toDeadLetterMessage()` and an exception filter make the documented
  "dead-letter now" recipe.
- **Testing.** `@nest-native/sqs/testing`: `InMemorySqs` (SQS's visibility,
  receipt-handle, receive-count and redrive semantics, and FIFO queues with
  group order and locking, the 5-minute deduplication window and sequence
  numbers, strict about every argument), `VirtualClock` and `SqsTestModule`,
  which creates a `.fifo` queue name as a FIFO queue. One semantics contract
  runs against it and against a real endpoint (ElasticMQ in CI).
- **Peers.** `class-validator` is an optional peer at `^0.14.0 || ^0.15.0`, so
  an application on `class-validator` 0.15 installs without `ERESOLVE`. The
  package never imports it: validation runs in the application's own
  `ValidationPipe`.
