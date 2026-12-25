# Sample 02: enhancers

A guard, an interceptor, a pipe and an exception filter around one handler; an
error mapper that deletes what a retry cannot fix; and a message that keeps
failing, retried with a backoff until the redrive policy moves it.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Consumers](https://nest-native.dev/sqs/docs/consumers/), [Errors and Retries](https://nest-native.dev/sqs/docs/errors-and-retries/).

```bash
npm run test --workspace nest-native-sqs-sample-02-enhancers
npm run start --workspace nest-native-sqs-sample-02-enhancers
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-02-enhancers
```
