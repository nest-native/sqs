# Sample 00: showcase

The parts together, in four feature modules. An order goes through a guard, a
pipe and a request-scoped consumer, then on to a FIFO queue and to a queue
consumed in batches. A poison message goes to the dead-letter queue on its first
attempt. A global interceptor, the health check and pausing a consumer at
runtime are in it too.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Consumers](https://nest-native.dev/sqs/docs/consumers/), [Errors and Retries](https://nest-native.dev/sqs/docs/errors-and-retries/), [Operations](https://nest-native.dev/sqs/docs/operations/).

```bash
npm run test --workspace nest-native-sqs-showcase
npm run start --workspace nest-native-sqs-showcase
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-showcase
```
