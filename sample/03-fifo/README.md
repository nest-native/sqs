# Sample 03: fifo

A ledger ordered per account. One account's failed entry holds the entries
behind it, and no other account's. A repeated send is dropped by SQS.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [FIFO Queues](https://nest-native.dev/sqs/docs/fifo-queues/).

```bash
npm run test --workspace nest-native-sqs-sample-03-fifo
npm run start --workspace nest-native-sqs-sample-03-fifo
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-03-fifo
```
