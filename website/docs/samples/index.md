# Samples

Seven small applications in
[`sample/`](https://github.com/nest-native/sqs/tree/main/sample). They run in
memory, so they need neither AWS nor Docker, and CI runs every one.

- New to the package? Read `01-producer`, then `02-enhancers`.
- Want everything in one place? `00-showcase`.
- Coming from `@ssut/nestjs-sqs`? `06-migration-from-ssut`, next to the
  [Migration Guide](../migration.md).

The [catalog](catalog.md) says what each one shows.

## Run them

From the repository root, after `npm install` and
`npm run build --workspace @nest-native/sqs`:

```bash
npm run ci:sample                                              # every sample's types and smoke test
npm run test --workspace nest-native-sqs-sample-03-fifo        # one of them
npm run start --workspace nest-native-sqs-sample-03-fifo       # run it and read its log
```

## Against an emulator

`start` talks to a real endpoint when `SQS_ENDPOINT` is set, and creates the
queues it needs there. With Docker:

```bash
npm run infra:up     # ElasticMQ on 127.0.0.1:19324
SQS_ENDPOINT=http://127.0.0.1:19324 npm run start --workspace nest-native-sqs-sample-03-fifo
npm run infra:down
```

## How they are laid out

- `src/app.module.ts` holds the application: its providers, its queues and its
  `SqsModule` options.
- `src/main.ts` runs it, and `scripts/smoke.ts` tests it against `InMemorySqs`
  with a virtual clock.
- `src/local-sqs.ts` creates the queues, in memory or on the emulator. An
  application has no such file: its queues come from infrastructure code, and
  `SqsModule.forRoot()` goes in `AppModule`.
