// A process that owns scratch PostgreSQL servers (e2e/support/scratch-postgres.ts), and the other
// processes scratch.e2e.ts needs:
//
//   node scratch-owner.ts freeport-fails   startScratchPrimary with net's listen failing (EMFILE):
//                                          prints `made <dir>` for each directory mkdtemp makes,
//                                          then `rejected <message>`
//   node scratch-owner.ts hold             a primary and its standby in withScratch: prints
//                                          `ready <json>` (dir, ports) and waits to be killed
//   node scratch-owner.ts sweep <dir>...   sweepScratch narrowed to <dir>...: prints
//                                          `swept <json>` ({removed, unknown}) and exits
//   node scratch-owner.ts harmless         a process that isn't a server: prints `received <sig>`
//                                          for each signal it gets, `tick` every 100 ms

import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import net from 'node:net';

const mode = process.argv[2];
if (mode === 'freeport-fails') {
  const mkdtemp = fs.mkdtempSync;
  Object.assign(fs, {
    mkdtempSync: (prefix: string, options?: fs.EncodingOption) => {
      const made = mkdtemp(prefix, options);
      console.log(`made ${made}`);
      return made;
    },
  });
  // The helper imports mkdtempSync by name: this makes the name see the wrapper.
  syncBuiltinESMExports();
  net.Server.prototype.listen = function listen(): never {
    throw Object.assign(new Error('injected listen EMFILE'), { code: 'EMFILE' });
  };
}

if (mode === 'harmless') {
  for (const signal of ['SIGQUIT', 'SIGTERM', 'SIGINT', 'SIGHUP', 'SIGUSR1', 'SIGUSR2'] as const) process.on(signal, () => console.log(`received ${signal}`));
  console.log(`ready ${process.pid}`);
  setInterval(() => console.log('tick'), 100);
} else {
  const { pgBin, startScratchPrimary, sweepScratch, withScratch } = await import('../../support/scratch-postgres.ts');
  if (mode === 'freeport-fails') {
    try {
      const primary = await startScratchPrimary(pgBin());
      await primary.stop();
      console.log('started');
    } catch (error) {
      console.log(`rejected ${(error as Error).message}`);
    }
  } else if (mode === 'hold') {
    await withScratch(pgBin(), { standby: true }, async (s) => {
      console.log(`ready ${JSON.stringify({ dir: s.primary.dir, port: s.primary.port, standbyPort: s.standbyPort })}`);
      await new Promise(() => {
        setInterval(() => {}, 60_000);
      });
    });
  } else if (mode === 'sweep') {
    const dirs = process.argv.slice(3);
    const unknown: string[] = [];
    const removed = await sweepScratch({ only: (dir) => dirs.includes(dir), unknown: (dir) => unknown.push(dir) });
    console.log(`swept ${JSON.stringify({ removed, unknown })}`);
  } else {
    console.error(`unknown mode ${String(mode)}`);
    process.exit(2);
  }
}
