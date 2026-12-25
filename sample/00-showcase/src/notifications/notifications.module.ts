import { Module } from '@nestjs/common';
import { SqsModule } from '@nest-native/sqs';
import { NotificationsConsumer } from './notifications.consumer';

/** `forFeature` registers consumer classes for a feature module. */
@Module({ imports: [SqsModule.forFeature([NotificationsConsumer])] })
export class NotificationsModule {}
