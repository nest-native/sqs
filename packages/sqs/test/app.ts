import { Logger, Provider } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { InMemorySqs } from '../testing/in-memory-sqs';
import { SqsTestModule, SqsTestModuleOptions } from '../testing/sqs-test.module';
import { VirtualClock } from '../testing/virtual-clock';
import { createRecordingLogger, RecordingLogger } from './helpers';

export interface TestApp {
  moduleRef: TestingModule;
  sqs: InMemorySqs;
  clock: VirtualClock;
  logs: RecordingLogger;
}

/** A Nest application on an in-memory SQS, bootstrapped, with its logs recorded. */
export async function bootApp(
  providers: Provider[],
  options: SqsTestModuleOptions = {},
  imports: unknown[] = [],
): Promise<TestApp> {
  const logs = createRecordingLogger();
  Logger.overrideLogger(logs);
  const sqs = options.sqs ?? new InMemorySqs({ autoCreateQueues: true });
  const moduleRef = await Test.createTestingModule({
    imports: [SqsTestModule.forRoot({ ...options, sqs }), ...(imports as [])],
    providers,
  })
    .setLogger(logs)
    .compile();
  await moduleRef.init();
  return { moduleRef, sqs, clock: sqs.clock as VirtualClock, logs };
}
