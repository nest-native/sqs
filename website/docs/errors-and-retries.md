# Errors and Retries

Returning deletes the message. An error that no exception filter handled goes
to the error mapper:

```ts
SqsModule.forRoot({
  errorMapper: (error, ctx) => (error instanceof UnknownEventError ? 'delete' : 'retry'),
  retryBackoff: { initialDelaySeconds: 1, maxDelaySeconds: 300, multiplier: 2, jitter: 'equal' },
});
```

- `'retry'` (the default for every error) makes the message visible again after
  a delay that grows with its `ApproximateReceiveCount`: `initialDelaySeconds ×
  multiplier^(count − 1)`, capped, jittered, never below one second, and never
  past the 12 hours SQS allows from the receive. SQS keeps the count, so the
  backoff survives restarts. `retryBackoff: false` leaves the visibility alone:
  the message returns when its visibility timeout expires.
- `'delete'` drops the message.
- A mapper that throws, or answers anything else, retries.

A message that keeps failing reaches the queue's **dead-letter queue** through
its redrive policy, after `maxReceiveCount` receives: SQS moves it atomically,
and DLQ redrive can return it to its source. Configure one for every consumed
queue.

## Dead-letter now

When a failure is certain, an exception filter can move the message at once:

```ts
@Catch(PoisonMessageError)
@Injectable()
export class DeadLetterFilter implements ExceptionFilter {
  constructor(private readonly producer: SqsProducerService) {}

  async catch(_error: PoisonMessageError, host: ArgumentsHost): Promise<void> {
    const ctx = host.switchToRpc().getContext<SqsContext>();
    await this.producer.send('orders-dlq', toDeadLetterMessage(ctx));
  }
}
```

The filter is awaited before the message is settled, and it handled the error,
so the message is deleted after the copy is sent. `toDeadLetterMessage` keeps
the body byte for byte and the message attributes. A copy sent this way records
no source queue: to redrive it, name the destination.

## Manual control

`ctx.delete()` deletes the message now (the transport then does not delete it
again, and an error thrown afterwards cannot retry it). `ctx.changeVisibility(s)`
changes its visibility, counted from now, and stops the heartbeat for that
message: its visibility is the handler's to keep from then on.
