// A TypeScript SDK worker for the e2e tests: the tasks of tasks.ts, until SIGTERM or SIGINT.
//
//   node worker.ts [--queues a,b] [--lease ms] [--concurrency n] [--poll ms] [--grace ms]
//                  [--abandon ms] [--page n] [--debug-values] [--stuck exit|warn]
//
// E2E_SPIN_LOG={"match": text, "ms": n, "marker": path} gives the worker a logger of the
// application's that prints every record and, on the first whose message contains `match`, runs
// spinThenLate(marker, ms): user code the SDK calls whenever it logs.

import { parseArgs } from 'node:util';

import { ConsoleLogger, type LogFields, type Logger, type LogLevel } from '../../../sdk/typescript/src/index.ts';
import { app, closeFx } from './tasks.ts';
import { spinThenLate } from './spin.ts';
import './tasks-more.ts';
import './tasks-waits.ts';

function spinningLogger(spec: { match: string; ms: number; marker: string }): Logger {
  const base = new ConsoleLogger({ name: 'ripresa.worker' });
  let spun = false;
  const at = (level: LogLevel) => (message: string, fields?: LogFields): void => {
    base[level](message, fields);
    if (spun || !message.includes(spec.match)) return;
    spun = true;
    spinThenLate(spec.marker, spec.ms);
  };
  return { debug: at('debug'), info: at('info'), warn: at('warn'), error: at('error') };
}

const spinLog = process.env.E2E_SPIN_LOG;

const { values } = parseArgs({
  options: {
    queues: { type: 'string' },
    // Leases of 2 s are lost to connection and statement timeouts on a loaded machine: tests about
    // lease timing pass their own (STATUS, lease lengths in tests).
    lease: { type: 'string', default: '10000' },
    concurrency: { type: 'string', default: '1' },
    poll: { type: 'string', default: '200' },
    grace: { type: 'string', default: '30000' },
    abandon: { type: 'string', default: '5000' },
    page: { type: 'string', default: '500' },
    'debug-values': { type: 'boolean', default: false },
    stuck: { type: 'string', default: 'exit' },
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
  debugValues: values['debug-values'],
  stuckHandler: values.stuck === 'warn' ? 'warn' : 'exit',
  ...(spinLog ? { logger: spinningLogger(JSON.parse(spinLog) as { match: string; ms: number; marker: string }) } : {}),
});

await worker.run();
await closeFx();
await app.close();
console.log('worker exited');
process.exit(0);
