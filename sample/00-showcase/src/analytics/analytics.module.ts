import { Module } from '@nestjs/common';
import { SqsModule } from '@nest-native/sqs';
import { AnalyticsConsumer } from './analytics.consumer';

@Module({ imports: [SqsModule.forFeature([AnalyticsConsumer])] })
export class AnalyticsModule {}
