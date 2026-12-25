import { CreateQueueCommand, GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import type { DynamicModule } from '@nestjs/common';
import { SqsModule, type SqsModuleOptions, systemClock } from '@nest-native/sqs';
import {
  InMemorySqs,
  type InMemorySqsOptions,
  type InMemorySqsQueueAttributes,
  SqsTestModule,
} from '@nest-native/sqs/testing';

/** A queue the sample needs. In production your infrastructure code creates it. */
export interface QueueDefinition {
  name: string;
  attributes?: InMemorySqsQueueAttributes;
  /** The redrive policy: where a message goes after `maxReceiveCount` receives. */
  deadLetter?: { queue: string; maxReceiveCount: number };
}

/** An in-memory SQS holding `queues`; list a dead-letter queue before its source. */
export function createInMemorySqs(
  queues: QueueDefinition[],
  options: InMemorySqsOptions = {},
): InMemorySqs {
  const sqs = new InMemorySqs(options);
  for (const { name, attributes, deadLetter } of queues) {
    sqs.createQueue(name, {
      ...attributes,
      ...(deadLetter && redrive(sqs.queueArn(deadLetter.queue), deadLetter.maxReceiveCount)),
    });
  }
  return sqs;
}

/**
 * `SqsModule` for `npm run start`: in memory, on the real clock, unless
 * `SQS_ENDPOINT` names an emulator such as ElasticMQ (`npm run infra:up` at the
 * repository root). An application configures `SqsModule` directly instead.
 */
export async function connectSqs(
  queues: QueueDefinition[],
  options: Omit<SqsModuleOptions, 'client' | 'driverFactory' | 'clock'>,
): Promise<DynamicModule> {
  const endpoint = process.env.SQS_ENDPOINT;
  if (!endpoint) {
    return SqsTestModule.forRoot({
      ...options,
      sqs: createInMemorySqs(queues, { clock: systemClock }),
    });
  }

  // Emulators accept any credentials, but the SDK refuses to send without some.
  const client = {
    endpoint,
    region: 'us-east-1',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  };
  await createQueues(new SQSClient(client), queues);
  // A sample exits as soon as it is done, instead of waiting for its long polls.
  return SqsModule.forRoot({ ...options, client, shutdown: { abortReceive: true } });
}

async function createQueues(client: SQSClient, queues: QueueDefinition[]): Promise<void> {
  const arns = new Map<string, string>();
  for (const { name, attributes, deadLetter } of queues) {
    const { QueueUrl } = await client.send(
      new CreateQueueCommand({
        QueueName: name,
        Attributes: {
          ...attributes,
          ...(deadLetter && redrive(arns.get(deadLetter.queue), deadLetter.maxReceiveCount)),
        },
      }),
    );
    const { Attributes } = await client.send(
      new GetQueueAttributesCommand({ QueueUrl, AttributeNames: ['QueueArn'] }),
    );
    arns.set(name, Attributes?.QueueArn ?? '');
  }
  client.destroy();
}

function redrive(deadLetterTargetArn: string | undefined, maxReceiveCount: number) {
  return { RedrivePolicy: JSON.stringify({ deadLetterTargetArn, maxReceiveCount }) };
}
