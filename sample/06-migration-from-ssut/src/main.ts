import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { connectSqs } from './local-sqs';
import { OrdersHandler } from './orders.handler';
import { OrdersProducer } from './orders.producer';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  app.enableShutdownHooks(); // SIGTERM drains the handlers, as `globalStopOptions` configured
  const handler = app.get(OrdersHandler);
  handler.failAuditOnce = 'order-1';
  await app.get(OrdersProducer).place({ id: 'order-1' });
  await until(() => handler.handled.length >= 1 && handler.audited.length >= 1);
  await app.close();
}

void bootstrap();
