# Sample 01: producer

`send` with attributes and a delay, `sendBatch` with any number of messages, a
message refused before it leaves, and what `SqsBatchSendError` says when a
request fails.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Producer](https://nest-native.dev/sqs/docs/producer/).

```bash
npm run test --workspace nest-native-sqs-sample-01-producer
npm run start --workspace nest-native-sqs-sample-01-producer
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-01-producer
```
