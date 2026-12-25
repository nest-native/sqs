# Module

```ts
SqsModule.forRoot({
  client: { region: 'eu-west-1' },                  // an SQSClient configuration, or an SQSClient
  clients: { us: { region: 'us-east-1' } },          // named clients: other regions or accounts
  queues: {
    orders: 'orders-prod',                           // a name, resolved with GetQueueUrl (cached)
    audit: { name: 'audit-events', client: 'us' },   // a name on a named client
    partner: { name: 'events', ownerAccountId: '210987654321' }, // cross-account by name
    billing: 'https://sqs.eu-west-1.amazonaws.com/123456789012/billing', // a URL, used as is
  },
  consumerDefaults: { concurrency: 4 },
});
```

`SqsModule.forRootAsync({ imports, inject, useFactory, extraProviders })`
builds the same options from injected configuration, so queue names come from
`ConfigService` and never from `process.env` read while a decorator runs.
`forRoot` and `forRootAsync` are global unless `isGlobal: false`.
`SqsModule.forFeature([Handlers])` registers handler classes in a feature module.

Handlers and the producer name queues by key. A key that is not configured is
taken as a queue name on the default client, so `@SqsHandler('orders')` works
with no `queues` entry at all.

## Configuration from a provider

```ts
SqsModule.forRootAsync({
  imports: [ConfigModule],
  inject: [ConfigService],
  useFactory: (config: ConfigService) => ({
    client: { region: config.getOrThrow('AWS_REGION') },
    queues: { orders: { url: config.getOrThrow('ORDERS_QUEUE_URL'), concurrency: 5 } },
  }),
});
```

`extraProviders` registers providers next to the options, for a factory whose
dependencies live in no other module.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `client` | the SDK's defaults | an `SQSClient` configuration, or an existing `SQSClient` |
| `clients` | none | named clients, for other regions or accounts |
| `queues` | none | logical queues by key: a name, a URL, or an object with [consumer options](consumers.md#options) |
| `consumerDefaults` | none | consumer options every queue inherits |
| `errorMapper` | always `'retry'` | [what happens](errors-and-retries.md) to a message whose handler failed |
| `retryBackoff` | 1 s doubling to 300 s, with jitter | the delay before a retry, or `false` |
| `shutdown` | `{ drainTimeoutMs: 20_000, abortReceive: false }` | [graceful shutdown](graceful-shutdown.md) |
| `producer` | `{ maxMessageBytes: 1_048_576 }` | the largest message [the producer](producer.md) sends |
| `isGlobal` | `true` | register the module globally |

A client you pass in is yours to destroy. Clients the module creates are
destroyed when the application shuts down, after the consumers have drained.
