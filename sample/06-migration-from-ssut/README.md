# Sample 06: migration from ssut

An `@ssut/nestjs-sqs` application after its port, with the old line in a comment
above each new one.

Start with [`src/app.module.ts`](src/app.module.ts). [`scripts/smoke.ts`](scripts/smoke.ts)
walks through the behaviour step by step, on an in-memory SQS and a virtual clock.
Documentation: [Migration Guide](https://nest-native.dev/sqs/docs/migration/).

```bash
npm run test --workspace nest-native-sqs-sample-06-migration-from-ssut
npm run start --workspace nest-native-sqs-sample-06-migration-from-ssut
```

`start` runs in memory too, unless `SQS_ENDPOINT` names an emulator:

```bash
npm run infra:up
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-06-migration-from-ssut
```
