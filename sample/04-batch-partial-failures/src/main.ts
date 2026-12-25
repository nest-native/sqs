import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { SqsProducerService } from '@nest-native/sqs';
import { AppModule, queueDefinitions, sqsOptions } from './app.module';
import { connectSqs } from './local-sqs';
import { ReadingsStore } from './readings.store';
import { until } from './until';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createApplicationContext({
    module: AppModule,
    imports: [await connectSqs(queueDefinitions, sqsOptions)],
  });
  const store = app.get(ReadingsStore);
  store.refused.add('sensor-3');
  setTimeout(() => store.refused.clear(), 1_500); // registered while its reading is retried

  await app.get(SqsProducerService).sendBatch(
    'readings',
    Array.from({ length: 10 }, (_, n) => ({ body: { sensorId: `sensor-${n}`, celsius: 20 + n } })),
  );
  await until(() => store.rows.length >= 10);
  await app.close();
}

void bootstrap();
