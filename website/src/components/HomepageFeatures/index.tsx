import type {ReactNode} from 'react';
import clsx from 'clsx';
import Heading from '@theme/Heading';
import styles from './styles.module.css';

type FeatureItem = {
  title: string;
  icon: string;
  description: ReactNode;
};

const FeatureList: FeatureItem[] = [
  {
    title: 'One Handler Per Queue',
    icon: 'Nest',
    description: (
      <>
        Put <code>@SqsHandler</code> on a method of any provider. Guards,
        interceptors, pipes and filters run around it, and returning deletes the
        message.
      </>
    ),
  },
  {
    title: 'Retries With A Backoff',
    icon: 'Retry',
    description: (
      <>
        A failed message is retried after a delay that grows with the number of
        times SQS delivered it. SQS keeps the count, so the backoff survives a
        restart.
      </>
    ),
  },
  {
    title: 'FIFO Order, Side By Side',
    icon: 'FIFO',
    description: (
      <>
        Each message group runs one message at a time, in order, while different
        groups run together. A failure holds only its own group.
      </>
    ),
  },
  {
    title: 'Batches With Partial Failures',
    icon: 'Batch',
    description: (
      <>
        Take a whole receive in one call, mark the messages that failed, and only
        those come back.
      </>
    ),
  },
  {
    title: 'The SDK, Directly',
    icon: 'SDK',
    description: (
      <>
        <code>@aws-sdk/client-sqs</code> is the only library underneath, and it is
        a peer. The published package has no dependencies.
      </>
    ),
  },
  {
    title: 'Tests Without AWS',
    icon: 'Test',
    description: (
      <>
        <code>InMemorySqs</code> keeps visibility timeouts, receipt handles, redrive
        and FIFO groups, on a clock your test moves.
      </>
    ),
  },
];

function Feature({title, icon, description}: FeatureItem) {
  return (
    <div className={clsx('col col--4')}>
      <div className="text--center padding-horiz--md feature-card">
        <div className={styles.featureIcon}>{icon}</div>
        <Heading as="h3">{title}</Heading>
        <p>{description}</p>
      </div>
    </div>
  );
}

export default function HomepageFeatures(): ReactNode {
  return (
    <section className={styles.features}>
      <div className="container">
        <div className="row">
          {FeatureList.map((props, idx) => (
            <Feature key={idx} {...props} />
          ))}
        </div>
      </div>
    </section>
  );
}
