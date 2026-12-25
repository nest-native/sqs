import { Injectable, Logger } from '@nestjs/common';

/** What each consumer did, in order. The smoke test reads it. */
@Injectable()
export class MessageLog {
  readonly entries: string[] = [];
  private readonly logger = new Logger(MessageLog.name);

  add(entry: string): void {
    this.entries.push(entry);
    this.logger.log(entry);
  }
}
