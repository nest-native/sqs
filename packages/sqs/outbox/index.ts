/**
 * The SQS transport for the official `@nestjs/outbox`. Import it from
 * `@nest-native/sqs/outbox`; the main entry point never loads `@nestjs/outbox`.
 * That package is ESM-only, so this entry point needs Node.js 22.12 or newer.
 */
export * from './sqs-outbox.transport';
