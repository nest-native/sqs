# Sample 05: outbox

An order and its message committed in one transaction, published by the official
`@nestjs/outbox` relay, and charged once although the message arrives twice. A
rolled-back order publishes nothing.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Transactional Outbox](https://nest-native.dev/sqs/docs/outbox/).

```bash
npm run test --workspace nest-native-sqs-sample-05-outbox
npm run start --workspace nest-native-sqs-sample-05-outbox
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-05-outbox
```
