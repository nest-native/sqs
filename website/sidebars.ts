import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

const sidebars: SidebarsConfig = {
  docsSidebar: [
    {
      type: 'category',
      label: 'Getting Started',
      items: ['introduction', 'quick-start', 'migration'],
    },
    {
      type: 'category',
      label: 'Consuming',
      items: [
        'consumers',
        'errors-and-retries',
        'fifo-queues',
        'batch-handlers',
        'visibility-heartbeat',
        'graceful-shutdown',
      ],
    },
    {
      type: 'category',
      label: 'Producing',
      items: ['producer', 'outbox'],
    },
    {
      type: 'category',
      label: 'Configuration and Operations',
      items: ['module', 'operations', 'emulators'],
    },
    'testing',
    {
      type: 'category',
      label: 'Samples',
      items: ['samples/index', 'samples/catalog'],
    },
    {
      type: 'category',
      label: 'Project Reference',
      items: ['api-reference', 'support-policy', 'quality-and-ci', 'release', 'contributing'],
    },
  ],
};

export default sidebars;
