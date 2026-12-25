# Quality and CI

`npm run ci` runs the local gate. CI runs the same steps as separate jobs.

| Step | What it checks |
| --- | --- |
| `typecheck` | The package and every sample. |
| `test:cov` | The suite, with 100% of statements, branches, functions and lines covered. |
| `complexity:check` | A cognitive complexity of at most 15 per function. |
| `release:check` | README links and versions, sample versions, published peer ranges against the documented ones, the NestJS version the tree resolves, and the tarball's contents. |
| `ci:docs` | This site builds, with no broken link. |
| `security:audit` | The published package's supply chain. |
| `ci:sample` | Every sample's types and its smoke test. |

CI adds jobs that install the oldest and newest NestJS 11 and the oldest supported
`@aws-sdk/client-sqs` on top of the lockfile, and run the suite on each.

## Against a real endpoint

The same contract tests run against `InMemorySqs` and against
[ElasticMQ](https://github.com/softwaremill/elasticmq), so the in-memory SQS
cannot drift from a real one unnoticed. The ElasticMQ job also runs a Nest
application end to end, and fails if any of its tests was skipped.

With Docker, run it locally:

```bash
npm run infra:up
npm run test:full
npm run infra:down
```
