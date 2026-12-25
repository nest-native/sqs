import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { BillingLedger } from './billing.consumer';
import { connectSqs } from './local-sqs';
import { OrdersService } from './orders.service';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  const orders = app.get(OrdersService);
  await orders.place({ orderId: 'order-1', customerId: 'acme', total: 150 });
  await orders.place({ orderId: 'order-2', customerId: 'acme', total: 20 });
  await until(() => app.get(BillingLedger).charges.length >= 2);
  await app.close();
}

void bootstrap();
