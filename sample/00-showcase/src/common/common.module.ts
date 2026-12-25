import { Global, Module } from '@nestjs/common';
import { MessageLog } from './message-log.service';

@Global()
@Module({ providers: [MessageLog], exports: [MessageLog] })
export class CommonModule {}
