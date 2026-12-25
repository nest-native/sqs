# Sample 04: batch partial failures

Ten messages in one insert. The refused row is the only message retried, and an
insert that fails as a whole deletes nothing.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Batch Handlers](https://nest-native.dev/sqs/docs/batch-handlers/).

```bash
npm run test --workspace nest-native-sqs-sample-04-batch-partial-failures
npm run start --workspace nest-native-sqs-sample-04-batch-partial-failures
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-04-batch-partial-failures
```
