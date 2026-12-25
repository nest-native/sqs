# API Reference

What each entry point exports. The types carry their own documentation, which
editors show.

## `@nest-native/sqs`

| Export | See |
| --- | --- |
| `SqsModule`, `SqsModuleOptions`, `SqsModuleAsyncOptions`, `SqsQueueOptions` | [Module](module.md) |
| `SqsHandler`, `SqsConsumer`, `SqsHandlerOptions`, `SqsConsumerOptions`, `SqsHeartbeatOptions` | [Consumers](consumers.md) |
| `SqsMessage`, `SqsAttributes`, `SqsCtx`, `SqsRawMessage`, `SqsContext` | [Consumers](consumers.md#parameters) |
| `SqsBatchContext` | [Batch Handlers](batch-handlers.md) |
| `SqsHandlerTimeoutError` | [Consumers](consumers.md#handler-timeout) |
| `SqsErrorMapper`, `SqsErrorBehavior`, `defaultSqsErrorMapper`, `SqsRetryBackoffOptions`, `DEFAULT_SQS_RETRY_BACKOFF`, `toDeadLetterMessage` | [Errors and Retries](errors-and-retries.md) |
| `SqsProducerService`, `SqsOutgoingMessage`, `SqsSendResult`, `SqsSendError`, `SqsBatchSendError`, `SqsMessageValidationError` | [Producer](producer.md) |
| `InjectSqsClient`, `SqsClients` | [Producer](producer.md) |
| `SqsConsumerRegistry`, `SqsConsumerHandle`, `SqsConsumerStatus` | [Operations](operations.md) |
| `SqsHealthIndicator`, `SqsHealthCheckOptions`, `SqsHealthStatus` | [Operations](operations.md#health-check) |
| `SQS_MAX_BATCH_ENTRIES`, `SQS_MAX_MESSAGE_ATTRIBUTES`, `SQS_MAX_MESSAGE_BYTES`, `SQS_MAX_VISIBILITY_SECONDS`, `SQS_MAX_WAIT_TIME_SECONDS` | SQS's own limits |
| `SqsDriver`, `SqsDriverFactory`, `createAwsSqsDriver`, `SqsClock`, `systemClock` | advanced: the seam the in-memory SQS plugs into |

## `@nest-native/sqs/testing`

`SqsTestModule`, `InMemorySqs`, `InMemorySqsError` and `VirtualClock`: see
[Testing](testing.md).

## `@nest-native/sqs/outbox`

`SqsOutboxTransport` and `SqsOutboxTransportOptions`: see
[Transactional Outbox](outbox.md).
