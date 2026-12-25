import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { SqsProducerService } from '@nest-native/sqs';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { connectSqs } from './local-sqs';
import { PaymentsConsumer } from './payments.consumer';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  const producer = app.get(SqsProducerService);
  const consumer = app.get(PaymentsConsumer);
  const attributes = { tenant: 'acme' };

  consumer.outages = 1; // the first attempt fails, and is retried a second later
  await producer.send('payments', { body: { id: 'pay-1', amount: 150 }, attributes });
  await producer.send('payments', { body: { id: 'pay-2', amount: 20 }, attributes });
  await until(() => consumer.captured.length >= 2);
  await app.close();
}

void bootstrap();
