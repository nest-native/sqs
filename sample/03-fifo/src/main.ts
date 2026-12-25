import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { LedgerConsumer } from './ledger.consumer';
import { LedgerService } from './ledger.service';
import { connectSqs } from './local-sqs';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  const consumer = app.get(LedgerConsumer);
  const run = Date.now(); // new ids per run: SQS remembers old ones for 5 minutes
  const entry = (accountId: string, n: number) => ({ id: `${accountId}-${n}-${run}`, accountId, amount: n });

  // ada-1 fails once: ada-2 waits for it, while grace's entries go on.
  consumer.failOnce.add(`ada-1-${run}`);
  await app
    .get(LedgerService)
    .postAll([entry('ada', 1), entry('ada', 2), entry('grace', 1), entry('grace', 2)]);
  await until(() => consumer.applied.length >= 4);
  await app.close();
}

void bootstrap();
