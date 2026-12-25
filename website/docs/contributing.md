# Contributing

Issues and pull requests are welcome at
[nest-native/sqs](https://github.com/nest-native/sqs).

- `npm install`, then `npm test`. The tests need neither Docker nor AWS.
- Run `npm run ci` before opening a pull request. See
  [Quality and CI](quality-and-ci.md).
- A change to what the package does with SQS needs a case in the suite that runs
  against a real endpoint, not only in memory.
- The package keeps `"dependencies": {}`.
- [`GUIDELINES_NEST_SQS.md`](https://github.com/nest-native/sqs/blob/main/GUIDELINES_NEST_SQS.md)
  records the design rules and the reasons for them.

Report a vulnerability through
[SECURITY.md](https://github.com/nest-native/sqs/blob/main/SECURITY.md), not in an
issue.
