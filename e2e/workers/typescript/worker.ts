// A TypeScript SDK worker for the e2e tests: the tasks of tasks.ts, until SIGTERM or SIGINT.
//
//   node worker.ts [--queues a,b] [--lease ms] [--concurrency n] [--poll ms] [--grace ms]
//                  [--abandon ms] [--page n]

import { parseArgs } from 'node:util';

import { app, closeFx } from './tasks.ts';

const { values } = parseArgs({
  options: {
    queues: { type: 'string' },
    lease: { type: 'string', default: '2000' },
    concurrency: { type: 'string', default: '1' },
    poll: { type: 'string', default: '200' },
    grace: { type: 'string', default: '30000' },
    abandon: { type: 'string', default: '5000' },
    page: { type: 'string', default: '500' },
  },
});

const worker = app.worker({
  ...(values.queues ? { queues: values.queues.split(',') } : {}),
  leaseMs: Number(values.lease),
  concurrency: Number(values.concurrency),
  pollIntervalMs: Number(values.poll),
  shutdownGraceMs: Number(values.grace),
  abandonAfterMs: Number(values.abandon),
  checkpointPage: Number(values.page),
});

await worker.run();
await closeFx();
await app.close();
console.log('worker exited');
process.exit(0);
