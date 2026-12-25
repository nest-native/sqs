# Operations

## Consumers at runtime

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

## IAM permissions

- Consumer: `sqs:ReceiveMessage`, `sqs:DeleteMessage`,
  `sqs:ChangeMessageVisibility`, `sqs:GetQueueUrl` (queue names), and
  `sqs:GetQueueAttributes` for the bootstrap read (optional: without it, the
  consumer warns and uses its `visibilityTimeout` option).
- Health check: `sqs:GetQueueAttributes` on every queue it checks.
- Producer: `sqs:SendMessage`, `sqs:GetQueueUrl`.
- Queues encrypted with a customer key: `kms:Decrypt`, and
  `kms:GenerateDataKey` for producers.

The batch operations need no permission of their own.
