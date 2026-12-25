# Emulators

Point the client at the emulator and use queue names:

```ts
SqsModule.forRoot({
  client: {
    endpoint: 'http://localhost:9324',
    region: 'us-east-1',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  },
});
```

With `endpoint` set, the SDK sends every request there, and its "QueueUrl
differs from SQSClient resolved endpoint" warning does not appear. The SDK has
spoken the AWS JSON protocol since `@aws-sdk/client-sqs` 3.446.0, so the
emulator must too: ElasticMQ from 1.4.0, or LocalStack.

ElasticMQ is not AWS. Where the package's tests found it behaving differently
from what AWS documents (ElasticMQ 1.7.1):

- `SendMessageBatch` on a FIFO queue returns no `SequenceNumber` (a single
  `SendMessage` does), so `send()` and `sendBatch()` resolve without one; the
  received message still carries it. Its sequence numbers are small integers,
  where AWS's are large (128-bit) and non-consecutive.
- A receive retried with the same `ReceiveRequestAttemptId` returns the same
  messages with new receipt handles and a higher receive count; AWS returns the
  same receipt handles.
- A FIFO message may carry a per-message `DelaySeconds` of 0; AWS documents
  that a FIFO queue takes no per-message delay (`SqsProducerService` refuses
  one either way).
