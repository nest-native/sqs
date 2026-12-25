import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule, queueDefinitions, queues } from './app.module';
import { InvoicesConsumer } from './invoices.consumer';
import { InvoicesService } from './invoices.service';
import { connectSqs } from './local-sqs';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, { queues })],
  });
  const invoices = app.get(InvoicesService);
  const consumer = app.get(InvoicesConsumer);

  const { messageId } = await invoices.issue({ id: 'inv-1', customerId: 'acme', total: 150 });
  Logger.log(`SQS stored message ${messageId}`, 'Bootstrap');

  const batch = Array.from({ length: 25 }, (_, index) => ({
    id: `inv-${index + 2}`,
    customerId: 'acme',
    total: 10,
  }));
  const results = await invoices.issueAll(batch);
  Logger.log(`SQS stored a batch of ${results.length} messages`, 'Bootstrap');

  await until(() => consumer.received.length >= 26);
  await app.close();
}

void bootstrap();
