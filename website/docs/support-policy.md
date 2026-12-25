# Support Policy

| Item | Supported | Tested in CI |
| --- | --- | --- |
| Node.js | `>=22.12` | 22.12.0, the newest 22, and 24 (build and types) |
| NestJS | `^11.0.0 \|\| ^12.0.0` | 11.0.0, the newest 11, and 12 |
| `@aws-sdk/client-sqs` | `^3.600.0` | 3.600.0 and a current release |
| `@nestjs/outbox` | `^1.0.0`, optional | 1.x |
| class-validator, Zod | `^0.14.0 \|\| ^0.15.0`, `^3.0.0 \|\| ^4.0.0`, optional | not used by the package itself |
| SQS | Amazon SQS, or an emulator that speaks the AWS JSON protocol | ElasticMQ 1.7.1 |

NestJS 12 and `@nestjs/outbox` are ESM-only, and Node.js loads them from CommonJS
without a flag from 22.12.0 on. That is where the floor comes from.

CI runs against ElasticMQ, not against AWS. [Emulators](emulators.md) lists where
the two were found to differ.

## Dependencies

The published package has none: `"dependencies": {}`. The SDK and NestJS are peer
dependencies, so an application has one copy of each, in the version it chose.

## Versions

The package is on `0.x`, so a minor version may change the API. The
[changelog](https://github.com/nest-native/sqs/blob/main/CHANGELOG.md) says what
to do when one does.
