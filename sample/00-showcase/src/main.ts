import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { MessageLog } from './common/message-log.service';
import { connectSqs } from './local-sqs';
import { NotificationsConsumer } from './notifications/notifications.consumer';
import { OperationsService } from './operations/operations.service';
import { OrdersService } from './orders/orders.service';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  app.enableShutdownHooks(); // SIGTERM drains the consumers before the process exits

  const run = Date.now(); // new ids per run: a FIFO queue remembers old ones for 5 minutes
  app.get(NotificationsConsumer).failOnce.add(`order-1-${run}`);
  const orders = app.get(OrdersService);
  await orders.place({ id: `order-1-${run}`, customerId: 'ada', total: 150 });
  await orders.place({ id: `order-2-${run}`, customerId: 'grace', total: 20 });

  const { entries } = app.get(MessageLog);
  await until(() => entries.filter(entry => entry.startsWith('notified')).length >= 2);
  const { sqs } = await app.get(OperationsService).health();
  Logger.log(`SQS is ${sqs.status}: ${Object.keys(sqs.queues).join(', ')}`, 'Bootstrap');
  await app.close();
}

void bootstrap();
