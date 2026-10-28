// Kills the process groups an e2e worker started, if the worker dies before its teardown can.
//
// support/processes.ts starts one reaper per e2e worker, on first use, and writes "+<pgid>" when it
// starts a process group and "-<pgid>" once the group is gone. When stdin closes (the worker
// exited or was killed) or the reaper is interrupted, it SIGKILLs every group still registered.

import { createInterface } from 'node:readline';

const groups = new Set<number>();

function killAll(): void {
  for (const pgid of groups) {
    try {
      process.kill(-pgid, 'SIGKILL');
    } catch {
      // Already gone.
    }
  }
  groups.clear();
}

createInterface({ input: process.stdin })
  .on('line', (line) => {
    const pgid = Number(line.slice(1));
    // Never -1 (every process we may signal) or -0 (our own group).
    if (!Number.isSafeInteger(pgid) || pgid <= 1) return;
    if (line.startsWith('+')) groups.add(pgid);
    else if (line.startsWith('-')) groups.delete(pgid);
  })
  .on('close', () => {
    killAll();
    process.exit(0);
  });

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) {
  process.on(signal, () => {
    killAll();
    process.exit(0);
  });
}
