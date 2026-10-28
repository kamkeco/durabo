// Stands in for an e2e worker that dies: starts a ticker family through support/processes.ts,
// prints "family <pid> <child pid>", and waits to be killed. The harness test kills it and
// expects the reaper to take the family down.

import { join } from 'node:path';

import { SCRIPTS_DIR } from '../paths.ts';
import { Processes } from '../processes.ts';

const procs = new Processes();
const family = await procs.node('family', join(SCRIPTS_DIR, 'ticker.ts'), ['--children', '1', '--interval', '100'], { ready: 'ready' });
const child = await family.waitForLine(/^child (\d+)$/);
console.log(`family ${family.pid} ${child.match[1]}`);
setInterval(() => {}, 1_000);
