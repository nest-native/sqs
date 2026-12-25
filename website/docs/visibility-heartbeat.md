# Visibility Heartbeat

While a consumer holds a message — running its handler, or waiting behind an
earlier message of its FIFO group — the heartbeat extends its visibility, so
the message does not reappear to other consumers in the middle of its
processing:

```ts
SqsModule.forRoot({
  consumerDefaults: { heartbeat: { intervalSeconds: 15, extendBySeconds: 60 } },
});
```

- Every `intervalSeconds` (default: half the visibility timeout, at least 1)
  each held message gets a new visibility of `extendBySeconds` (default: the
  visibility timeout), in `ChangeMessageVisibilityBatch` calls. The first
  extension comes one interval after the receive, so a short handler costs no
  call.
- No extension passes the 12 hours SQS allows a message to stay invisible after
  a receive: the extension that reaches that limit is the last, with a warning.
- It is on by default, and needs the visibility timeout: when the queue's
  attributes cannot be read and `visibilityTimeout` is not set, it is off, with
  one warning; a visibility timeout of 0 or 1 second leaves no room for it
  either. `heartbeat: false` turns it off.
